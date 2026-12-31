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
//! Relais des mondes hébergés (`relay.mistly.cc`) : relie un joueur Mistly au monde solo d'un autre,
//! ouvert sur le PC de celui-ci. Aucun monde ne tourne ici : le relais fait passer des octets
//! (chiffrés par Minecraft) d'un WebSocket à l'autre et n'écrit rien. Voir `docs/conception.md`.
//!
//! Chaque requête porte un ticket signé par mistly.cc (`Authorization: Bearer …`) :
//! - `GET /v1/host` (WebSocket) : l'hôte ouvre son monde. Son premier message est son réglage
//!   (`mondes::Reglages`), renvoyé à chaque changement ; il reçoit `{"type":"open"}`, puis
//!   `{"type":"guest","id":…,"uuid":…,"name":…}` à chaque invité.
//! - `GET /v1/host/{id}` (WebSocket) : l'hôte vient chercher cet invité (l'identifiant, tiré au
//!   hasard et envoyé à lui seul, sert de preuve). Puis des octets, dans les deux sens.
//! - `GET /v1/join` (WebSocket) : un invité entre. 404 : fermé (ou pas pour lui), 409 : plein.
//! - `GET /v1/status` : ce monde est-il ouvert, et combien y jouent.
//!
//! Variables : `RELAY_PUBLIC_KEY` (obligatoire), `PORT` (3200), `RELAY_MAX_WORLDS` (300),
//! `RELAY_WORLD_MBITS` (20). `mistly-relay --keygen` crée la paire de clés.

mod mondes;
mod ticket;

use axum::Json;
use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout};

use mondes::{INVITES_MAX, Monde, Mondes, Place, Refus, Reglages};
use ticket::{Role, Ticket, Verificateur};

/// Un message : un morceau de ce que Minecraft envoie, jamais plus.
const MESSAGE_MAX: usize = 64 * 1024;
/// Sans rien recevoir pendant ce temps, l'autre est parti (Minecraft parle toutes les 15 s, et le
/// relais demande un signe à l'hôte toutes les 25 s).
const SILENCE: Duration = if cfg!(test) { Duration::from_secs(3) } else { Duration::from_secs(75) };
const SIGNE: Duration = if cfg!(test) { Duration::from_secs(1) } else { Duration::from_secs(25) };
/// Temps laissé au jeu de l'hôte pour venir chercher un invité.
const ACCUEIL: Duration = Duration::from_secs(10);

pub struct Etat {
    verificateur: Verificateur,
    mondes: Mondes,
}

pub fn maintenant() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn hasard() -> String {
    let mut o = [0u8; 24];
    SystemRandom::new().fill(&mut o).expect("pas de hasard");
    URL_SAFE_NO_PAD.encode(o)
}

fn erreur(code: StatusCode, texte: &str) -> Response {
    (code, Json(json!({ "error": texte }))).into_response()
}

/// Le ticket de la requête, pour ce rôle.
fn ticket(etat: &Etat, entetes: &HeaderMap, role: Role) -> Result<Ticket, Response> {
    entetes
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .and_then(|t| etat.verificateur.verifier(t, maintenant()))
        .filter(|t| t.role == role)
        .ok_or_else(|| erreur(StatusCode::UNAUTHORIZED, "bad ticket"))
}

/// Le ticket d'une connexion : il ne sert qu'une fois, et pas trop souvent.
fn ticket_unique(etat: &Etat, entetes: &HeaderMap, role: Role) -> Result<Ticket, Response> {
    let t = ticket(etat, entetes, role)?;
    if !etat.mondes.autorise(&t.sub, true) {
        return Err(erreur(StatusCode::TOO_MANY_REQUESTS, "too many"));
    }
    if !etat.mondes.premiere_fois(&t, maintenant()) {
        return Err(erreur(StatusCode::UNAUTHORIZED, "used ticket"));
    }
    Ok(t)
}

fn regler(ws: WebSocketUpgrade) -> WebSocketUpgrade {
    ws.max_message_size(MESSAGE_MAX).max_frame_size(MESSAGE_MAX)
}

/// Attend la fin du monde.
async fn ferme(fin: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = fin.wait_for(|f| *f).await;
}

async fn hote(State(etat): State<Arc<Etat>>, entetes: HeaderMap, ws: WebSocketUpgrade) -> Response {
    match ticket_unique(&etat, &entetes, Role::Host) {
        Ok(t) => regler(ws).on_upgrade(move |ws| tenir(etat, t, ws)),
        Err(r) => r,
    }
}

/// La connexion de l'hôte, tant que son monde est ouvert.
async fn tenir(etat: Arc<Etat>, t: Ticket, mut ws: WebSocket) {
    let Ok(Some(Ok(Message::Text(premier)))) = timeout(ACCUEIL, ws.recv()).await else { return };
    let Some(reglages) = Reglages::lire(&premier) else { return };
    let (tx, mut rx) = mpsc::channel::<String>(32);
    let Some(monde) = etat.mondes.ouvrir(&t.sub, reglages, tx) else {
        let _ = ws.send(Message::Text(json!({ "type": "full" }).to_string().into())).await;
        return;
    };
    let mut fin = monde.fin.subscribe();
    let (mut envoi, mut reception) = ws.split();
    let mut signe = tokio::time::interval(SIGNE);
    // compté d'un message reçu au suivant : nos propres signes ne le repoussent pas
    let mut limite = Instant::now() + SILENCE;
    if envoi.send(Message::Text(json!({ "type": "open" }).to_string().into())).await.is_ok() {
        loop {
            let ok = tokio::select! {
                () = ferme(&mut fin) => {
                    let _ = envoi.send(Message::Text(json!({ "type": "replaced" }).to_string().into())).await;
                    false
                }
                _ = signe.tick() => envoi.send(Message::Ping(Vec::new().into())).await.is_ok(),
                Some(texte) = rx.recv() => envoi.send(Message::Text(texte.into())).await.is_ok(),
                () = tokio::time::sleep_until(limite) => false,
                recu = reception.next() => {
                    limite = Instant::now() + SILENCE;
                    match recu {
                        Some(Ok(Message::Text(texte))) => match Reglages::lire(&texte) {
                            Some(r) => {
                                *monde.reglages.lock().unwrap() = r;
                                true
                            }
                            None => false,
                        },
                        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => false,
                        Some(Ok(_)) => true,
                    }
                }
            };
            if !ok {
                break;
            }
        }
    }
    etat.mondes.fermer(&t.sub, &monde);
}

async fn accueillir(State(etat): State<Arc<Etat>>, Path(id): Path<String>, ws: WebSocketUpgrade) -> Response {
    match etat.mondes.repondre(&id) {
        Some(envoi) => regler(ws).on_upgrade(move |ws| async move {
            let _ = envoi.send(ws);
        }),
        None => erreur(StatusCode::NOT_FOUND, "gone"),
    }
}

async fn entrer(State(etat): State<Arc<Etat>>, entetes: HeaderMap, ws: WebSocketUpgrade) -> Response {
    let t = match ticket_unique(&etat, &entetes, Role::Guest) {
        Ok(t) => t,
        Err(r) => return r,
    };
    match etat.mondes.entrer(&t) {
        Ok(place) => regler(ws).on_upgrade(move |ws| relier(etat, t, place, ws)),
        Err(Refus::Ferme) => erreur(StatusCode::NOT_FOUND, "closed"),
        Err(Refus::Plein) => erreur(StatusCode::CONFLICT, "full"),
    }
}

/// Un invité : prévient l'hôte, attend qu'il vienne le chercher, puis fait passer les octets.
async fn relier(etat: Arc<Etat>, t: Ticket, place: Place, invite: WebSocket) {
    let monde = &place.0;
    let id = hasard();
    let attente = etat.mondes.attendre(&id, &t.world);
    let annonce = json!({ "type": "guest", "id": id, "uuid": t.sub, "name": t.name }).to_string();
    let hote = match monde.vers_hote.try_send(annonce) {
        Ok(()) => timeout(ACCUEIL, attente).await.ok().and_then(Result::ok),
        Err(_) => None,
    };
    etat.mondes.oublier(&id);
    let Some(hote) = hote else { return };
    let (invite_envoi, invite_reception) = invite.split();
    let (hote_envoi, hote_reception) = hote.split();
    let mut fin = monde.fin.subscribe();
    // dès qu'un côté s'arrête, l'autre aussi
    tokio::select! {
        () = passer(monde, invite_reception, hote_envoi) => {}
        () = passer(monde, hote_reception, invite_envoi) => {}
        () = ferme(&mut fin) => {}
    }
}

async fn passer(monde: &Monde, mut de: SplitStream<WebSocket>, mut vers: SplitSink<WebSocket, Message>) {
    while let Ok(Some(Ok(message))) = timeout(SILENCE, de.next()).await {
        match message {
            Message::Binary(octets) => {
                monde.debit.passer(octets.len()).await;
                if vers.send(Message::Binary(octets)).await.is_err() {
                    break;
                }
            }
            Message::Ping(_) | Message::Pong(_) => {}
            Message::Text(_) | Message::Close(_) => break,
        }
    }
    let _ = timeout(Duration::from_secs(1), vers.close()).await;
}

async fn statut(State(etat): State<Arc<Etat>>, entetes: HeaderMap) -> Response {
    let t = match ticket(&etat, &entetes, Role::Guest) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !etat.mondes.autorise(&t.sub, false) {
        return erreur(StatusCode::TOO_MANY_REQUESTS, "too many");
    }
    match etat.mondes.trouver(&t) {
        Ok(m) => {
            let r = m.reglages.lock().unwrap();
            // l'hôte compte aussi
            let joueurs = m.invites.load(Ordering::Relaxed) + 1;
            Json(json!({ "open": true, "players": joueurs, "max": INVITES_MAX + 1, "version": r.version, "protocol": r.protocol })).into_response()
        }
        Err(_) => Json(json!({ "open": false })).into_response(),
    }
}

async fn sante(State(etat): State<Arc<Etat>>) -> Response {
    let (mondes, invites) = etat.mondes.compte();
    Json(json!({ "ok": true, "worlds": mondes, "guests": invites })).into_response()
}

fn routes(etat: Arc<Etat>) -> Router {
    Router::new()
        .route("/health", get(sante))
        .route("/v1/host", get(hote))
        .route("/v1/host/{id}", get(accueillir))
        .route("/v1/join", get(entrer))
        .route("/v1/status", get(statut))
        .with_state(etat)
}

fn nombre(nom: &str, defaut: usize) -> usize {
    std::env::var(nom).ok().and_then(|v| v.trim().parse().ok()).filter(|n| *n > 0).unwrap_or(defaut)
}

fn creer_cles() {
    use ring::signature::{Ed25519KeyPair, KeyPair};
    let mut graine = [0u8; 32];
    SystemRandom::new().fill(&mut graine).expect("pas de hasard");
    let paire = Ed25519KeyPair::from_seed_unchecked(&graine).expect("clé");
    println!("mistly.cc     RELAY_SIGNING_KEY={}", URL_SAFE_NO_PAD.encode(graine));
    println!("Mistly-Relay  RELAY_PUBLIC_KEY={}", URL_SAFE_NO_PAD.encode(paire.public_key().as_ref()));
}

#[tokio::main]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("--keygen") {
        creer_cles();
        return;
    }
    let Some(verificateur) = std::env::var("RELAY_PUBLIC_KEY").ok().and_then(|k| Verificateur::depuis(&k)) else {
        eprintln!("RELAY_PUBLIC_KEY manque ou n'est pas une clé Ed25519 en base64url (mistly-relay --keygen)");
        std::process::exit(1);
    };
    let debit = nombre("RELAY_WORLD_MBITS", 20) as f64 * 1e6 / 8.0;
    let etat = Arc::new(Etat { verificateur, mondes: Mondes::new(nombre("RELAY_MAX_WORLDS", 300), debit) });
    let port = nombre("PORT", 3200);
    let ecoute = tokio::net::TcpListener::bind(format!("0.0.0.0:{port}")).await.expect("port déjà pris");
    println!("Mistly Relay sur le port {port}");
    // un arrêt (déploiement) coupe les parties : rien à écrire, inutile d'attendre leur fin
    tokio::select! {
        r = axum::serve(ecoute, routes(etat)) => r.expect("serveur"),
        () = arret() => {}
    }
}

async fn arret() {
    #[cfg(unix)]
    {
        let mut terme = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal");
        tokio::select! {
            _ = terme.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::essais::{paire, signer, ticket, verificateur};
    use tokio_tungstenite::tungstenite::{self, Message as Msg, client::IntoClientRequest};

    type Prise = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

    async fn serveur() -> String {
        let etat = Arc::new(Etat { verificateur: verificateur(&paire(7)), mondes: Mondes::new(10, 1e8) });
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let adresse = l.local_addr().unwrap().to_string();
        tokio::spawn(async move { axum::serve(l, routes(etat)).await.unwrap() });
        adresse
    }

    async fn joindre(adresse: &str, chemin: &str, t: Option<&Ticket>) -> Result<Prise, u16> {
        let mut r = format!("ws://{adresse}{chemin}").into_client_request().unwrap();
        if let Some(t) = t {
            r.headers_mut().insert("authorization", format!("Bearer {}", signer(&paire(7), t)).parse().unwrap());
        }
        match tokio_tungstenite::connect_async(r).await {
            Ok((ws, _)) => Ok(ws),
            Err(tungstenite::Error::Http(r)) => Err(r.status().as_u16()),
            Err(e) => panic!("{e}"),
        }
    }

    async fn texte(ws: &mut Prise) -> serde_json::Value {
        loop {
            match ws.next().await.unwrap().unwrap() {
                Msg::Text(t) => return serde_json::from_str(&t).unwrap(),
                Msg::Ping(_) => {}
                autre => panic!("{autre:?}"),
            }
        }
    }

    async fn ouvrir(adresse: &str, jti: &str) -> Prise {
        let mut h = joindre(adresse, "/v1/host", Some(&ticket(Role::Host, 'b', 'b', false, jti))).await.unwrap();
        h.send(Msg::text(r#"{"mode":"friends","version":"26.3","protocol":776}"#)).await.unwrap();
        assert_eq!(texte(&mut h).await["type"], "open");
        h
    }

    #[tokio::test]
    async fn un_invite_joue_puis_part() {
        let a = serveur().await;
        let ami = |j: &str| ticket(Role::Guest, 'a', 'b', true, j);
        // pas encore ouvert ; pas un ami ; sans ticket ; mauvais rôle
        assert_eq!(joindre(&a, "/v1/join", Some(&ami("1"))).await.err(), Some(404));
        let mut h = ouvrir(&a, "h").await;
        assert_eq!(joindre(&a, "/v1/join", Some(&ticket(Role::Guest, 'c', 'b', false, "2"))).await.err(), Some(404));
        assert_eq!(joindre(&a, "/v1/join", None).await.err(), Some(401));
        assert_eq!(joindre(&a, "/v1/host", Some(&ami("3"))).await.err(), Some(401));

        let mut g = joindre(&a, "/v1/join", Some(&ami("4"))).await.unwrap();
        assert_eq!(joindre(&a, "/v1/join", Some(&ami("4"))).await.err(), Some(401), "ticket déjà utilisé");
        let annonce = texte(&mut h).await;
        assert_eq!((annonce["type"].as_str(), annonce["uuid"].as_str()), (Some("guest"), Some("a".repeat(32).as_str())));
        let chemin = format!("/v1/host/{}", annonce["id"].as_str().unwrap());
        // envoyé avant que l'hôte arrive : rien ne se perd
        g.send(Msg::binary(vec![1, 2, 3])).await.unwrap();
        let mut c = joindre(&a, &chemin, None).await.unwrap();
        assert_eq!(joindre(&a, &chemin, None).await.err(), Some(404), "un invité se prend une fois");
        assert_eq!(c.next().await.unwrap().unwrap(), Msg::binary(vec![1, 2, 3]));
        // un gros envoi, dans l'autre sens, arrive entier et dans l'ordre
        for i in 0..100u8 {
            c.send(Msg::binary(vec![i; 32 * 1024])).await.unwrap();
        }
        for i in 0..100u8 {
            assert_eq!(g.next().await.unwrap().unwrap(), Msg::binary(vec![i; 32 * 1024]));
        }
        // l'invité part : l'hôte le voit
        g.close(None).await.unwrap();
        assert!(matches!(c.next().await, None | Some(Err(_) | Ok(Msg::Close(_)))));
    }

    #[tokio::test]
    async fn le_monde_ferme_avec_l_hote() {
        let a = serveur().await;
        let mut h = ouvrir(&a, "h").await;
        let mut g = joindre(&a, "/v1/join", Some(&ticket(Role::Guest, 'a', 'b', true, "1"))).await.unwrap();
        let id = texte(&mut h).await["id"].as_str().unwrap().to_string();
        let _c = joindre(&a, &format!("/v1/host/{id}"), None).await.unwrap();
        drop(h);
        let fin = timeout(Duration::from_secs(5), g.next()).await.expect("l'invité part avec l'hôte");
        assert!(matches!(fin, None | Some(Err(_) | Ok(Msg::Close(_)))));
        assert_eq!(joindre(&a, "/v1/join", Some(&ticket(Role::Guest, 'a', 'b', true, "2"))).await.err(), Some(404));
    }

    /// Un hôte dont la connexion ne répond plus (câble débranché) : son monde se ferme, même si le
    /// relais lui envoie encore ses signes.
    #[tokio::test]
    async fn un_hote_muet_est_parti() {
        let a = serveur().await;
        // jamais lue : aucune réponse aux signes du relais
        let _muet = ouvrir(&a, "h").await;
        let etat = |j: &str| ticket(Role::Guest, 'a', 'b', true, j);
        tokio::time::sleep(SILENCE + Duration::from_secs(2)).await;
        assert_eq!(joindre(&a, "/v1/join", Some(&etat("1"))).await.err(), Some(404));
    }

    #[tokio::test]
    async fn rouvrir_remplace_et_les_reglages_changent() {
        let a = serveur().await;
        let mut vieux = ouvrir(&a, "h1").await;
        let mut h = ouvrir(&a, "h2").await;
        assert_eq!(texte(&mut vieux).await["type"], "replaced");
        h.send(Msg::text(r#"{"mode":"mistly"}"#)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let inconnu = ticket(Role::Guest, 'c', 'b', false, "1");
        assert!(joindre(&a, "/v1/join", Some(&inconnu)).await.is_ok());
    }
}
