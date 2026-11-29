FireApp - National Live Dashboard (click-to-run)
================================================

WHAT THIS IS
  A modern, full-country live dashboard for the FireApp feeds:
    * EVERY reachable department (1,050 of them), on an OpenStreetMap map (no API key needed),
    * live vehicle positions (colored by fix age) and moving-unit GPS trails,
    * fire-station locations, and
    * REAL live interventions (fire/rescue calls) with pins and a call list.
  Drills ("VAJA") and tests ("TEST") are HIDDEN by default.
  Runs locally on your PC (127.0.0.1) and is READ-ONLY.

HOW IT WORKS (why it can show everything)
  A background poller refreshes all departments continuously with a request-rate
  cap (default ~12 req/s, full national sweep ~90s), keeping an in-memory cache.
  The dashboard reads the cache every few seconds, so the browser is never slow and
  the upstream server is not hammered more than the capped rate.

REQUIREMENTS
  * Windows 10/11
  * Python 3 (free): https://www.python.org/downloads/  (tick "Add python.exe to PATH")
    Standard library only - no pip installs.
  * Internet (feed + OpenStreetMap map tiles (no API key)).

HOW TO USE
  1. Unzip this folder onto your Desktop (keep files together).
  2. Double-click:  Start_FireApp_LiveMap.bat
  3. A "server" window opens and your browser opens http://127.0.0.1:8080 .
  4. To stop: close the "FireApp live server" window (or Ctrl+C in it).

DASHBOARD
  * TOP BAR: live counts (Depts, Units live, Active depts, Interventions, Tracks),
    a sweep progress bar (how much of the country has been refreshed), and a clock.
  * LEFT PANEL
      - Tabs: "Units" (departments) and "Interventions" (real calls).
      - Search box filters the current tab.
      - "active only" shows just departments with live units/tracks.
      - "stations" toggles the station dots on the map.
      - Click a row: Units -> fly to its unit/station; Interventions -> fly to the call.
  * MAP
      - vehicle dots: green <=10 min, amber 10 min-1 h; positions older than 1 h are
        hidden; lines = moving units;
        small dots = stations; large white-ringed red pins = real interventions.
      - The country auto-fits on first load.

OPTIONS (edit the .bat, or run livemap.py directly)
  set "DEPTS=1895,2597,2083"     only these departments (else whole country)
  set "LIMIT=300"                cap the number of departments (lighter)
  py -3 livemap.py --list depts_all.csv --rate 8 --poll-workers 6 --cycle 60
  py -3 livemap.py --list depts_all.csv --no-interventions      (map only)
  py -3 livemap.py --list depts_all.csv --show-drills          (include VAJA/TEST)

FILES
  * depts_all.csv                - 1,050 departments (drustvoID, name, monA). Sensitive!
  * open_interventions_VVI.csv   - the 69 "open" structured intervention records.
  * livemap.py                   - the dashboard server.

NOTES
  * Feed times are Europe/Ljubljana local; ages are computed in the browser.
  * If Windows Firewall asks, allow (only listens on 127.0.0.1, local).
  * Treat depts_all.csv / monA values as sensitive.
