# FireApp LiveMap — Namestitev na Railway

Projekt v tej mapi (`FireApp_livemap`) je v celoti pripravljen za gostovanje na **Railway**.

## Vključene datoteke za Railway
- `Dockerfile` — Python 3.12-slim slika z `tzdata` (`Europe/Ljubljana`) in samodejnim zagonom na `$PORT`.
- `railway.json` — konfiguracija gradnje (`DOCKERFILE`), `/health` preverjanje delovanja in samodejni ponovni zagon.
- `requirements.txt` — `tzdata` za pravilno časovno območje `Europe/Ljubljana`.
- `Procfile` — rezervni ukaz za zagon.
- `livemap.py` + `depts_all.csv` — aplikacija in seznam vseh 1050 društev.

## 1. način: Namestitev preko GitHuba (priporočeno)
1. Ustvari nov repozitorij na GitHubu in vanj naloži vsebino mape `FireApp_livemap`.
2. Na [railway.com](https://railway.com) klikni **New Project → Deploy from GitHub repo** in izberi svoj repozitorij.
3. Railway bo samodejno zaznal `Dockerfile` in `railway.json` ter zagnal strežnik.
4. V zavihku **Settings → Networking** klikni **Generate Domain**, da dobiš svoj javni `https://*.up.railway.app` naslov.

## 2. način: Namestitev z Railway CLI
```bash
npm i -g @railway/cli
railway login
cd FireApp_livemap
railway init
railway up
railway domain
```
