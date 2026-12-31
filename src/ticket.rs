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
//! Les tickets signés par mistly.cc (Ed25519) : qui est là, et pour un invité, quel monde il
//! demande et s'il est ami de l'hôte. Le relais n'a que la clé publique : il ne peut pas en créer.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde::{Deserialize, Serialize};

pub const AUDIENCE: &str = "mistly-relay";
/// Un ticket ne vit jamais plus longtemps, même si le site se trompait.
pub const DUREE_MAX: u64 = 120;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Host,
    Guest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ticket {
    pub aud: String,
    pub iat: u64,
    pub exp: u64,
    /// Identifiant unique : un ticket n'ouvre qu'une connexion.
    pub jti: String,
    pub role: Role,
    /// UUID du compte (32 chiffres hexadécimaux) et son pseudo
    pub sub: String,
    pub name: String,
    /// UUID de l'hôte dont le monde est demandé (le sien pour un hôte)
    pub world: String,
    #[serde(default)]
    pub friend: bool,
}

pub struct Verificateur(Vec<u8>);

impl Verificateur {
    /// La clé publique en base64url (`RELAY_PUBLIC_KEY`).
    pub fn depuis(texte: &str) -> Option<Self> {
        let cle = URL_SAFE_NO_PAD.decode(texte.trim().trim_end_matches('=')).ok()?;
        (cle.len() == 32).then_some(Self(cle))
    }

    /// `corps.signature`, les deux en base64url.
    pub fn verifier(&self, texte: &str, maintenant: u64) -> Option<Ticket> {
        if texte.len() > 2048 {
            return None;
        }
        let (corps, signature) = texte.split_once('.')?;
        let signature = URL_SAFE_NO_PAD.decode(signature).ok()?;
        UnparsedPublicKey::new(&ED25519, &self.0).verify(corps.as_bytes(), &signature).ok()?;
        let t: Ticket = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(corps).ok()?).ok()?;
        let hex = |s: &str| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit());
        let valide = t.aud == AUDIENCE
            && t.exp > maintenant
            && t.iat <= maintenant + 60
            && t.exp <= t.iat + DUREE_MAX
            && !t.jti.is_empty()
            && t.jti.len() <= 64
            && hex(&t.sub)
            && hex(&t.world)
            && t.name.len() <= 16
            && (t.role == Role::Guest || t.sub == t.world);
        valide.then_some(t)
    }
}

#[cfg(test)]
pub mod essais {
    use super::*;
    use ring::signature::{Ed25519KeyPair, KeyPair};

    pub fn paire(graine: u8) -> Ed25519KeyPair {
        Ed25519KeyPair::from_seed_unchecked(&[graine; 32]).unwrap()
    }

    pub fn verificateur(p: &Ed25519KeyPair) -> Verificateur {
        Verificateur(p.public_key().as_ref().to_vec())
    }

    pub fn signer(p: &Ed25519KeyPair, t: &Ticket) -> String {
        let corps = URL_SAFE_NO_PAD.encode(serde_json::to_vec(t).unwrap());
        format!("{corps}.{}", URL_SAFE_NO_PAD.encode(p.sign(corps.as_bytes()).as_ref()))
    }

    pub fn ticket(role: Role, sub: char, world: char, friend: bool, jti: &str) -> Ticket {
        let t = crate::maintenant();
        let id = |c: char| c.to_string().repeat(32);
        Ticket { aud: AUDIENCE.into(), iat: t, exp: t + 60, jti: jti.into(), role, sub: id(sub), name: format!("Joueur_{sub}"), world: id(world), friend }
    }

    #[test]
    fn verifie_et_refuse() {
        let p = paire(7);
        let v = verificateur(&p);
        let t = ticket(Role::Guest, 'a', 'b', true, "1");
        let m = t.iat;
        assert!(v.verifier(&signer(&p, &t), m).is_some_and(|t| t.friend));
        // autre clé, expiré, venu du futur, trop long, autre usage
        assert!(v.verifier(&signer(&paire(8), &t), m).is_none());
        assert!(v.verifier(&signer(&p, &t), m + 60).is_none());
        assert!(v.verifier(&signer(&p, &t), m - 100).is_none());
        assert!(v.verifier(&signer(&p, &Ticket { exp: m + 9999, ..t.clone() }), m).is_none());
        assert!(v.verifier(&signer(&p, &Ticket { aud: "mistly".into(), ..t.clone() }), m).is_none());
        // un hôte n'ouvre que son propre monde
        assert!(v.verifier(&signer(&p, &ticket(Role::Host, 'a', 'b', false, "2")), m).is_none());
        // corps changé après la signature
        let bon = signer(&p, &t);
        let autre = signer(&p, &ticket(Role::Guest, 'c', 'b', true, "3"));
        let melange = format!("{}.{}", autre.split_once('.').unwrap().0, bon.split_once('.').unwrap().1);
        assert!(v.verifier(&melange, m).is_none());
        assert!(v.verifier("", m).is_none());
    }
}
