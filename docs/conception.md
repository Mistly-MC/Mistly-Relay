# Mondes hébergés : conception

Accord de l'utilisateur le 31 décembre 2026 : version gratuite, réservée aux joueurs avec Mistly.

## But
Un joueur ouvre son monde solo à ses amis Mistly, sans ouvrir de port. Ils le rejoignent par
`<pseudo>.play.mistly.cc` dans leur liste de serveurs. Quand l'hôte n'est pas là, l'adresse le dit.
Le monde tourne sur le PC de l'hôte ; le serveur ne fait que passer des octets.

Pas dans cette version : joueurs sans Mistly, versions avant 1.20.1.

## Voies étudiées
- **Relais WebSocket sur le serveur actuel, le mod des deux côtés (choisie)** : 0 €, IP cachées
  derrière Cloudflare. Un joueur sans le mod ne peut pas entrer.
- Relais TCP public sur un VPS : ouvert à tous, mais payant (ou serveur gratuit Oracle, refusé).
- Cloudflare Workers : quota gratuit d'environ 28 h de mondes ouverts par jour en tout, trop court.
- Pair à pair : montre l'IP des joueurs.

## Parties
1. **Mistly-Web** `POST /api/client/world` (jeton du réseau) : signe un ticket Ed25519 de 60 s, qui
   dit qui on est, et pour un invité quel monde et s'il est ami de l'hôte. Aucun `joinServer` de plus.
2. **Mistly-Relay** (`relay.mistly.cc`, conteneur à part) : vérifie les tickets, tient en mémoire
   les mondes ouverts, relie un invité à l'hôte par une paire de WebSockets. N'écrit rien.
3. **Mistly-Client** : l'hôte ouvre le port du jeu sur 127.0.0.1 seulement et tient la connexion au
   relais ; chez l'invité, l'adresse mène à un petit pont local qui répond au statut ou relie au relais.

## Règles
- Le jeton Minecraft reste dans le jeu. Mojang vérifie l'invité auprès du jeu de l'hôte, comme en LAN,
  et l'hôte compare ce compte à celui du ticket.
- Le chiffrement de Minecraft va de l'invité à l'hôte : le relais ne lit pas la partie.
- Compte hors ligne (lié à un Mist ID) : Mojang ne le connaît pas. Le site a vérifié le Mist ID avant
  de signer le ticket, et le jeu de l'hôte ne demande pas Mojang pour lui. Il exige toujours l'UUID
  du ticket (version 3) : personne n'entre sous le pseudo d'un autre, ni sous un compte premium.
  Sans Mojang, Minecraft ne chiffre pas : la partie de cet invité n'a que TLS, jusqu'au relais puis
  du relais à l'hôte. Le relais ne la lit pas et n'en garde rien.
- Qui entre : amis (par défaut), joueurs Mistly, ou invités choisis. Les comptes bannis n'ont pas de ticket.
- Limites : un monde par compte, 8 invités, 20 Mbit/s par monde, 20 entrées et 120 statuts par
  minute et par compte.
- Un joueur qui n'a pas le droit d'entrer voit le monde comme fermé.
