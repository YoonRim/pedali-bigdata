# Front-end local Pedali.ma (React)

Tableau de bord web local, en une seule page : indicateurs par fenêtre de 10 minutes, activité par ville, chiffre d'affaires par ville et par zone, stations les plus sollicitées, rééquilibrage à prévoir et santé du pipeline.
Filtre par ville en haut, choix de la fenêtre à droite, bouton Graphique / Tableau sur le graphique principal.
Il ne lit que des fichiers JSON : **aucune modification de Docker**, aucun conteneur ajouté, aucun port du projet utilisé (le front-end écoute sur 5173).

## Lancer (PowerShell, depuis la racine du projet)

```powershell
cd frontend
npm install
npm run dev
```

Ouvrez http://localhost:5173 (ou http://localhost:5173/?ville=Rabat pour ouvrir directement une ville). Prérequis : Node.js 18 ou plus (`node -v`).

`npm run dev` commence par `npm run sync`, qui assemble `public/data/pedali.json` :
- il lit d'abord vos fichiers `../notebooks/results_partie*.json` (vos derniers résultats) ;
- à défaut, il utilise `seed-data/` (les résultats mesurés sur le cluster, fournis avec le front-end).
Le pied de page de l'interface indique la source utilisée.

## Rafraîchir après avoir relancé une partie

1. Relancez la partie voulue (elle réécrit `notebooks/results_partie*.json`).
2. Dans `frontend/` : `npm run sync`, puis rechargez la page (F5).

## Rafraîchir les KPI Gold (facultatif)

Le panneau « KPI Gold » vient de `frontend_kpi.json`. Pour le régénérer depuis la table Delta :

```powershell
docker exec -it jupyter python3 /workspace/notebooks/export_frontend_kpi.py --rows 48
cd frontend
npm run sync
```

Cette commande utilise le conteneur existant sans le modifier. Le script lit seulement la table Delta et écrit `notebooks/frontend_kpi.json`.
(Script ajouté mais non exécuté sur votre cluster : s'il échoue, envoyez le message d'erreur.)

## Construire une version statique

```powershell
npm run build      # dossier dist/
npm run preview
```

## Structure

| Fichier | Rôle |
| --- | --- |
| `tools/sync-data.mjs` | Assemble les JSON de résultats en `public/data/pedali.json` |
| `src/App.jsx` | Le tableau de bord (React, graphiques Recharts) |
| `seed-data/` | Résultats mesurés, utilisés si `notebooks/` n'a pas le fichier |
