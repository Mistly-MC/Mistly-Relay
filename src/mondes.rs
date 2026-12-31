//  ███╗   ███╗██╗███████╗████████╗██╗     ██╗   ██╗
//  ████╗ ████║██║██╔════╝╚══██╔══╝██║     ╚██╗ ██╔╝
//  ██╔████╔██║██║███████╗   ██║   ██║      ╚████╔╝
//  ██║╚██╔╝██║██║╚════██║   ██║   ██║       ╚██╔╝
//  ██║ ╚═╝ ██║██║███████║   ██║   ███████╗   ██║
//  ╚═╝     ╚═╝╚═╝╚══════╝   ╚═╝   ╚══════╝   ╚═╝
//
//  Mistly Relay · https://mistly.cc
//  Code : https://github.com/Mistly-MC/Mistly-Relay
//  Discord : https://discord.mistly.cc
//  Contact : hi@mistly.cc
//  Misty License 1.0 : free to use, modify and share, not to sell (LICENSE.txt)
//
//! Les mondes ouverts, en mémoire seulement : rien n'est écrit, aucune adresse IP n'est lue.

use axum::extract::ws::WebSocket;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

use crate::ticket::Ticket;

pub const INVITES_MAX: usize = 8;
const ENTREES_PAR_MINUTE: u32 = 20;
const STATUTS_PAR_MINUTE: u32 = 120;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Acces {
    Friends,
    Mistly,
    Invited,
}

/// Ce que l'hôte dit de son monde, en l'ouvrant puis à chaque changement.
#[derive(Debug, Clone, Deserialize)]
pub struct Reglages {
    pub mode: Acces,
    #[serde(default)]
    pub invited: HashSet<String>,
    /// Exclus par l'hôte
    #[serde(default)]
    pub blocked: HashSet<String>,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub protocol: i32,
}

impl Reglages {
    pub fn lire(texte: &str) -> Option<Self> {
        let r: Self = serde_json::from_str(texte).ok()?;
        (r.version.len() <= 32 && r.invited.len() <= 200 && r.blocked.len() <= 200).then_some(r)
    }

    pub fn permet(&self, t: &Ticket) -> bool {
        if t.sub == t.world || self.blocked.contains(&t.sub) {
            return false;
        }
        match self.mode {
            Acces::Friends => t.friend,
            Acces::Mistly => true,
            Acces::Invited => self.invited.contains(&t.sub),
        }
    }
}

/// Seau percé : au plus `par_seconde` octets par seconde, avec une réserve pour les pointes
/// (l'arrivée d'un joueur envoie beaucoup de chunks d'un coup).
pub struct Debit {
    par_seconde: f64,
    reserve: f64,
    etat: Mutex<(f64, Instant)>,
}

impl Debit {
    pub fn new(par_seconde: f64, reserve: f64) -> Self {
        Self { par_seconde, reserve, etat: Mutex::new((reserve, Instant::now())) }
    }

    /// Prend ces octets ; rend le temps à attendre avant de les envoyer.
    fn prendre(&self, octets: usize) -> Duration {
        let mut e = self.etat.lock().unwrap();
        let t = Instant::now();
        e.0 = (e.0 + t.duration_since(e.1).as_secs_f64() * self.par_seconde).min(self.reserve) - octets as f64;
        e.1 = t;
        if e.0 >= 0.0 { Duration::ZERO } else { Duration::from_secs_f64(-e.0 / self.par_seconde) }
    }

    pub async fn passer(&self, octets: usize) {
        let attente = self.prendre(octets);
        if !attente.is_zero() {
            tokio::time::sleep(attente).await;
        }
    }
}

pub struct Monde {
    numero: u64,
    pub reglages: Mutex<Reglages>,
    /// Ce qui part vers le jeu de l'hôte ; fermé : l'hôte est parti ou remplacé.
    pub vers_hote: mpsc::Sender<String>,
    pub invites: AtomicUsize,
    pub debit: Debit,
    /// Fermé avec le monde : les invités partent tout de suite.
    pub fin: tokio::sync::watch::Sender<bool>,
}

/// Une place prise dans un monde, rendue quand elle disparaît.
pub struct Place(pub Arc<Monde>);

impl Drop for Place {
    fn drop(&mut self) {
        self.0.invites.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Refus {
    /// Pas de monde ouvert, ou pas pour ce joueur (la même réponse : on ne dit pas qui joue)
    Ferme,
    Plein,
}

struct Attente {
    monde: String,
    envoi: oneshot::Sender<WebSocket>,
}

pub struct Mondes {
    mondes: Mutex<HashMap<String, Arc<Monde>>>,
    attentes: Mutex<HashMap<String, Attente>>,
    vus: Mutex<HashMap<String, u64>>,
    debits: Mutex<HashMap<(String, bool), (Instant, u32)>>,
    numero: AtomicU64,
    max: usize,
    octets_par_seconde: f64,
}

impl Mondes {
    pub fn new(max: usize, octets_par_seconde: f64) -> Self {
        Self {
            mondes: Mutex::default(),
            attentes: Mutex::default(),
            vus: Mutex::default(),
            debits: Mutex::default(),
            numero: AtomicU64::new(0),
            max,
            octets_par_seconde,
        }
    }

    /// Un ticket n'ouvre qu'une connexion.
    pub fn premiere_fois(&self, t: &Ticket, maintenant: u64) -> bool {
        let mut vus = self.vus.lock().unwrap();
        vus.retain(|_, exp| *exp > maintenant);
        vus.insert(t.jti.clone(), t.exp).is_none()
    }

    pub fn autorise(&self, compte: &str, entree: bool) -> bool {
        let mut d = self.debits.lock().unwrap();
        if d.len() > 20_000 {
            d.retain(|_, (debut, _)| debut.elapsed() < Duration::from_secs(60));
        }
        let e = d.entry((compte.to_string(), entree)).or_insert((Instant::now(), 0));
        if e.0.elapsed() >= Duration::from_secs(60) {
            *e = (Instant::now(), 0);
        }
        e.1 += 1;
        e.1 <= if entree { ENTREES_PAR_MINUTE } else { STATUTS_PAR_MINUTE }
    }

    /// Ouvre (ou remplace) le monde de ce compte. None : le relais est plein.
    pub fn ouvrir(&self, uuid: &str, reglages: Reglages, vers_hote: mpsc::Sender<String>) -> Option<Arc<Monde>> {
        let mut mondes = self.mondes.lock().unwrap();
        if !mondes.contains_key(uuid) && mondes.len() >= self.max {
            return None;
        }
        let monde = Arc::new(Monde {
            numero: self.numero.fetch_add(1, Ordering::Relaxed),
            reglages: Mutex::new(reglages),
            vers_hote,
            invites: AtomicUsize::new(0),
            debit: Debit::new(self.octets_par_seconde, self.octets_par_seconde * 2.0),
            fin: tokio::sync::watch::channel(false).0,
        });
        if let Some(ancien) = mondes.insert(uuid.to_string(), monde.clone()) {
            ancien.fin.send_replace(true);
        }
        Some(monde)
    }

    /// L'hôte est parti ; sans effet si un monde plus récent a pris la place.
    pub fn fermer(&self, uuid: &str, monde: &Monde) {
        monde.fin.send_replace(true);
        let mut mondes = self.mondes.lock().unwrap();
        if mondes.get(uuid).is_some_and(|m| m.numero == monde.numero) {
            mondes.remove(uuid);
            self.attentes.lock().unwrap().retain(|_, a| a.monde != uuid);
        }
    }

    /// Le monde demandé, s'il est ouvert à ce joueur.
    pub fn trouver(&self, t: &Ticket) -> Result<Arc<Monde>, Refus> {
        let monde = self.mondes.lock().unwrap().get(&t.world).cloned().ok_or(Refus::Ferme)?;
        let permis = monde.reglages.lock().unwrap().permet(t);
        if permis { Ok(monde) } else { Err(Refus::Ferme) }
    }

    pub fn entrer(&self, t: &Ticket) -> Result<Place, Refus> {
        let monde = self.trouver(t)?;
        monde.invites.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| (n < INVITES_MAX).then_some(n + 1)).map_err(|_| Refus::Plein)?;
        Ok(Place(monde))
    }

    pub fn attendre(&self, id: &str, monde: &str) -> oneshot::Receiver<WebSocket> {
        let (envoi, reception) = oneshot::channel();
        self.attentes.lock().unwrap().insert(id.to_string(), Attente { monde: monde.to_string(), envoi });
        reception
    }

    pub fn oublier(&self, id: &str) {
        self.attentes.lock().unwrap().remove(id);
    }

    /// L'hôte vient chercher cet invité : une seule fois.
    pub fn repondre(&self, id: &str) -> Option<oneshot::Sender<WebSocket>> {
        self.attentes.lock().unwrap().remove(id).map(|a| a.envoi)
    }

    pub fn compte(&self) -> (usize, usize) {
        let mondes = self.mondes.lock().unwrap();
        (mondes.len(), mondes.values().map(|m| m.invites.load(Ordering::Relaxed)).sum())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::Role;
    use crate::ticket::essais::ticket;

    fn reglages(json: &str) -> Reglages {
        Reglages::lire(json).unwrap()
    }

    #[test]
    fn qui_peut_entrer() {
        let ami = ticket(Role::Guest, 'a', 'b', true, "1");
        let autre = ticket(Role::Guest, 'c', 'b', false, "2");
        let r = reglages(r#"{"mode":"friends"}"#);
        assert!(r.permet(&ami) && !r.permet(&autre));
        let r = reglages(r#"{"mode":"mistly"}"#);
        assert!(r.permet(&ami) && r.permet(&autre));
        let r = reglages(&format!(r#"{{"mode":"invited","invited":["{}"]}}"#, "c".repeat(32)));
        assert!(!r.permet(&ami) && r.permet(&autre));
        // exclu : même ami, et pas soi-même
        let r = reglages(&format!(r#"{{"mode":"mistly","blocked":["{}"]}}"#, "a".repeat(32)));
        assert!(!r.permet(&ami) && r.permet(&autre));
        assert!(!r.permet(&ticket(Role::Guest, 'b', 'b', true, "3")));
        assert!(Reglages::lire(r#"{"mode":"everyone"}"#).is_none());
    }

    #[test]
    fn places_et_remplacement() {
        let m = Mondes::new(1, 1e6);
        let (tx, _rx) = mpsc::channel(4);
        let hote = "b".repeat(32);
        let t = ticket(Role::Guest, 'a', 'b', true, "1");
        assert_eq!(m.entrer(&t).err(), Some(Refus::Ferme));
        let ancien = m.ouvrir(&hote, reglages(r#"{"mode":"friends"}"#), tx.clone()).unwrap();
        // relais plein pour un autre, pas pour le même
        assert!(m.ouvrir(&"d".repeat(32), reglages(r#"{"mode":"friends"}"#), tx.clone()).is_none());
        let places: Vec<_> = (0..INVITES_MAX).map(|_| m.entrer(&t).unwrap()).collect();
        assert_eq!(m.entrer(&t).err(), Some(Refus::Plein));
        drop(places);
        assert_eq!(m.compte(), (1, 0));
        let neuf = m.ouvrir(&hote, reglages(r#"{"mode":"friends"}"#), tx).unwrap();
        assert!(*ancien.fin.borrow());
        // la fin de l'ancien ne ferme pas le nouveau
        m.fermer(&hote, &ancien);
        assert!(m.trouver(&t).is_ok());
        m.fermer(&hote, &neuf);
        assert_eq!(m.trouver(&t).err(), Some(Refus::Ferme));
    }

    #[test]
    fn tickets_et_debits() {
        let m = Mondes::new(1, 1e6);
        let t = ticket(Role::Guest, 'a', 'b', true, "1");
        assert!(m.premiere_fois(&t, t.iat) && !m.premiere_fois(&t, t.iat));
        assert_eq!((0..50).filter(|_| m.autorise("a", true)).count(), 20);
        assert!(m.autorise("a", false) && m.autorise("b", true));
        let d = Debit::new(1000.0, 2000.0);
        assert!(d.prendre(2000).is_zero());
        assert!((900..1100).contains(&(d.prendre(1000).as_millis() as u64)));
    }
}
