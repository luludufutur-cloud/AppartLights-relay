# AppartLights relais

Petit serveur WebSocket (Python) qui transmet les reglages de lampes entre les joueurs d'une meme salle pour le plugin Dalamud AppartLights.

- Salles identifiees par un hash (le serveur ne voit jamais le code en clair), etat garde en memoire uniquement, aucun nom de joueur, aucun journal.
- Variables : `PORT` (defaut 8765), `HOST` (defaut 0.0.0.0).
- Local : `pip install -r requirements.txt` puis `python server.py`.
- Heberge sur Render (Docker) : `wss://<nom>.onrender.com` dans le plugin.
