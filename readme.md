# Crypto Bot

## Lancer le bot et le tableau de bord

Ouvre un terminal dans le dossier du projet et lance l'API :

```powershell
python .\bot_api.py
```

Dans un second terminal ouvert dans le même dossier, lance le site :

```powershell
python -m http.server 5500 --bind 127.0.0.1
```

Ouvre ensuite <http://127.0.0.1:5500>.

Si les dépendances ne sont pas installées :

```powershell
python -m pip install -r .\requirements.txt
```
