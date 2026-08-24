#!/usr/bin/env python3
"""Repro du park MTP — version qui peut réellement le détecter (#3004).

⛔ POURQUOI CE SECOND BANC : le premier (`ab_mtp.py`) ne discriminait PAS. Il
envoyait des requêtes SÉPARÉES et comparait « avant / après » contention. Or le
park est INTRA-REQUÊTE : dans le correctif, l'état vit sur le batch mais est
indexé par l'`uid` de la requête, et il est DÉTRUIT dès que cet uid quitte le
batch —

    uids = getattr(gen_batch, "uids", None) or ()
    if state.uid in uids: return state
    delattr(gen_batch, "_omlx_mtp_park_state")

— donc chaque requête neuve repart d'un état vierge. Mesuré : la passe A, SANS
le correctif, rendait « +1,1 %, le MTP s'est dé-garé », et aucun park n'était
journalisé. Un banc qui rend le même verdict avec et sans le correctif ne mesure
pas le correctif.

⭐ CE BANC-CI : **UNE SEULE génération longue**, en streaming, dont on suit le
débit par fenêtres. On provoque une contention PENDANT qu'elle coule, puis on
regarde si le débit REMONTE **dans la même requête**. Sans #3004 le MTP reste
garé jusqu'à la fin de la requête ; avec, il doit ré-entrer après un palier de
128 tokens en décodage standard + backoff.

Usage :  python3 ab_mtp_park.py <port> [tokens]
"""
import json
import statistics
import sys
import threading
import time
import urllib.request

HOTE = "192.168.50.229"
MODELE = "/Users/alexandrenicaise/models/DeepSeek-V4-Flash-0731-MXFP4"


def _charge(port, arret, n=4):
    """Contention concurrente, pour faire garer le MTP de la requête longue."""
    def une():
        while not arret.is_set():
            corps = json.dumps({
                "model": MODELE,
                "messages": [{"role": "user",
                              "content": f"[bruit {time.time()}] Donne trois "
                                         f"exemples de structures de donnees."}],
                "max_tokens": 80, "temperature": 0.0}).encode()
            try:
                req = urllib.request.Request(
                    f"http://{HOTE}:{port}/v1/chat/completions", data=corps,
                    headers={"Content-Type": "application/json"})
                urllib.request.urlopen(req, timeout=120).read()
            except Exception:
                pass
    fils = [threading.Thread(target=une, daemon=True) for _ in range(n)]
    for f in fils:
        f.start()
    return fils


def longue_generation(port, max_tokens=3000, debut_charge=0.25, fin_charge=0.50,
                      duree_cible=180.0):
    """Une seule requête, en streaming. Débit suivi par fenêtres de 50 tokens.

    La contention est injectée entre `debut_charge` et `fin_charge` de la
    génération : il faut que le park survienne EN COURS de requête, et qu'il
    reste du chemin après pour observer une éventuelle ré-entrée."""
    corps = json.dumps({
        "model": MODELE,
        "messages": [{"role": "user", "content":
                      f"[{time.time()}] Redige un expose detaille et continu sur "
                      f"l'histoire des systemes d'exploitation, de Multics a nos "
                      f"jours. Sois exhaustif et ne t'arrete pas avant d'avoir "
                      f"tout couvert."}],
        "max_tokens": max_tokens, "temperature": 0.0, "stream": True}).encode()
    req = urllib.request.Request(f"http://{HOTE}:{port}/v1/chat/completions",
                                 data=corps,
                                 headers={"Content-Type": "application/json"})

    # ⚠️ On compte des CHUNKS SSE, pas des tokens : un chunk en porte plusieurs
    # (mesuré ~14 sur DeepSeek V4). Le débit affiché est donc en chunks/s et
    # n'est PAS comparable au tok/s du journal serveur. Ça reste valide pour ce
    # qu'on mesure — un RAPPORT avant/après dans la même requête — mais il ne
    # faut pas présenter ces chiffres comme des tokens par seconde.
    fenetres = []          # (index de chunk, débit instantané en chunks/s)
    arret = threading.Event()
    fils = None
    n = 0
    t0 = time.time()
    dernier = t0
    depuis_fenetre = 0

    with urllib.request.urlopen(req, timeout=1800) as r:
        for ligne in r:
            l = ligne.decode("utf-8", "replace").strip()
            if not l.startswith("data:"):
                continue
            p = l[5:].strip()
            if not p or p == "[DONE]":
                continue
            try:
                d = json.loads(p)
            except Exception:
                continue
            _delta = (d.get("choices") or [{}])[0].get("delta") or {}
            # ⛔ 24/08 — LA faute du banc v2 : on ne comptait que `content`.
            # DeepSeek V4 émet l'essentiel de ses tokens dans
            # `reasoning_content` (mode thinking) : mesuré, 210 tokens vus sur
            # 3000 réellement générés. Conséquence en cascade : le seuil de
            # contention (25 % de 3000 = 750) n'était JAMAIS atteint, donc les
            # threads de charge ne démarraient jamais, donc aucun park n'était
            # provoqué — et la baseline effondrée fabriquait une fausse
            # « récupération » de 832 %. Un banc peut être faux sans être lent.
            delta = _delta.get("content") or _delta.get("reasoning_content")
            if not delta:
                continue
            n += 1
            depuis_fenetre += 1
            if depuis_fenetre >= 50:
                maintenant = time.time()
                fenetres.append((n, depuis_fenetre / (maintenant - dernier)))
                dernier, depuis_fenetre = maintenant, 0
            # contention injectée EN COURS de génération
            # ⭐ Déclenchement sur le TEMPS, pas sur le compte de tokens : le
            # comptage est précisément ce qui a échoué. Le temps, lui, ne
            # dépend d'aucun champ de la réponse.
            ecoule = time.time() - t0
            if fils is None and ecoule >= duree_cible * debut_charge:
                print(f"    [{ecoule:.0f}s / {n} tok] → contention lancée")
                fils = _charge(port, arret)
            elif fils is not None and not arret.is_set() and ecoule >= duree_cible * fin_charge:
                print(f"    [{ecoule:.0f}s / {n} tok] → contention arrêtée")
                arret.set()

    arret.set()
    return n, time.time() - t0, fenetres


def verdict(fenetres, debut_charge, fin_charge, total):
    """Compare le débit AVANT la contention, PENDANT, et APRÈS — dans la MÊME
    requête. C'est le « après » qui répond à #3004."""
    a = [d for i, d in fenetres if i < total * debut_charge]
    p = [d for i, d in fenetres if total * debut_charge <= i < total * fin_charge]
    b = [d for i, d in fenetres if i >= total * fin_charge]
    if not (a and b):
        print("    échantillon insuffisant pour conclure")
        return
    ma, mb = statistics.median(a), statistics.median(b)
    mp = statistics.median(p) if p else float("nan")
    print(f"\n  ══ VERDICT (une seule requête) ══")
    print(f"     avant contention  : {ma:6.1f} tok/s  ({len(a)} fenêtres)")
    print(f"     pendant           : {mp:6.1f} tok/s  ({len(p)} fenêtres)")
    print(f"     après             : {mb:6.1f} tok/s  ({len(b)} fenêtres)")
    recup = 100 * mb / ma if ma else 0
    print(f"     récupération      : {recup:.0f} % du débit initial")
    if recup >= 85:
        print("     => le MTP a RÉ-ENTRÉ dans la requête (comportement #3004)")
    else:
        print("     => ⚠️ le débit NE revient PAS : park tenu jusqu'à la fin")
    print("\n  ⚠️ À croiser avec le journal du serveur : lignes park/re-enter,")
    print("     et `MTP[uid] finish=length tokens=N cycles=C` → acceptation = N/C.")


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 6247
    toks = int(sys.argv[2]) if len(sys.argv) > 2 else 3000
    print(f"════ repro du park MTP — port {port}, {toks} tokens en UNE requête ════")
    n, dt, fen = longue_generation(port, toks)
    print(f"\n  {n} tokens en {dt:.0f}s (moyenne {n/dt:.1f} tok/s), "
          f"{len(fen)} fenêtres de mesure")
    verdict(fen, 0.25, 0.50, n)
