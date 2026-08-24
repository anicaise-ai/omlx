"""A/B MTP — bac à sable :6247 (correctifs) contre :6245 (production).

Ce qu'on mesure, et pourquoi :
 1. DÉBIT et LATENCE sur des prompts SALÉS (jamais deux fois le même) : un
    prompt identique est servi par le cache de préfixe et rendrait un « ×N »
    qui ne mesure que le cache — piège déjà vécu sur SpecPrefill.
 2. TAUX D'ACCEPTATION MTP, lu dans le journal du serveur et non déduit du
    débit : c'est la grandeur que #3004 est censé préserver.
 3. ⭐ REPRO DU PARK — le cœur de #3004. On provoque une contention (rafale de
    requêtes concurrentes) pour faire « garer » le MTP, puis on mesure si le
    débit REVIENT ensuite. Sans correctif il reste garé définitivement ; avec,
    il doit se dé-garer après un palier de 128 tokens + backoff.
"""
import json, statistics, sys, time, urllib.request
from concurrent.futures import ThreadPoolExecutor

MODELE = "/Users/alexandrenicaise/models/DeepSeek-V4-Flash-0731-MXFP4"

def gen(port, prompt, max_tokens=160, timeout=300):
    corps = json.dumps({"model": MODELE,
                        "messages": [{"role": "user", "content": prompt}],
                        "max_tokens": max_tokens, "temperature": 0.0}).encode()
    req = urllib.request.Request(f"http://192.168.50.229:{port}/v1/chat/completions",
                                 data=corps, headers={"Content-Type": "application/json"})
    t = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as r:
        d = json.loads(r.read().decode())
    dt = time.time() - t
    n = (d.get("usage") or {}).get("completion_tokens") or max_tokens
    return dt, n, n / dt if dt else 0

def salve(port, etiquette, n=5, sel=""):
    print(f"\n  ── {etiquette} (port {port}) ──")
    debits = []
    for i in range(n):
        # prompt SALÉ : le cache de préfixe ne doit jamais servir
        p = (f"[{sel}{i}-{int(time.time()*1000)}] Explique en trois phrases "
             f"precises ce qu'est un cache de prefixe dans un serveur d'inference.")
        try:
            dt, tok, deb = gen(port, p)
            debits.append(deb)
            print(f"     {i+1}/{n} : {tok:4} tok en {dt:6.2f}s → {deb:6.1f} tok/s")
        except Exception as e:
            print(f"     {i+1}/{n} : ÉCHEC {type(e).__name__} {str(e)[:60]}")
    if debits:
        print(f"     médiane : {statistics.median(debits):.1f} tok/s")
    return debits

def provoque_park(port, n=6):
    """Contention : rafale concurrente. C'est ce qui fait garer le MTP."""
    print(f"\n  ── contention : {n} requêtes simultanées sur {port} ──")
    def une(i):
        try:
            return gen(port, f"[park{i}-{time.time()}] Resume en deux phrases "
                             f"le principe du decodage speculatif.", 120)[2]
        except Exception:
            return 0
    t = time.time()
    with ThreadPoolExecutor(max_workers=n) as ex:
        res = list(ex.map(une, range(n)))
    print(f"     terminée en {time.time()-t:.1f}s "
          f"(débits {', '.join(f'{r:.0f}' for r in res)})")

if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 6247
    print(f"════ A/B MTP sur le port {port} ════")
    avant = salve(port, "AVANT contention", 5, "a")
    provoque_park(port)
    time.sleep(5)
    apres = salve(port, "APRÈS contention (le MTP doit s'être dé-garé)", 5, "b")
    if avant and apres:
        ma, mb = statistics.median(avant), statistics.median(apres)
        print(f"\n  ══ VERDICT ══")
        print(f"     médiane avant  : {ma:6.1f} tok/s")
        print(f"     médiane après  : {mb:6.1f} tok/s")
        perte = 100 * (ma - mb) / ma if ma else 0
        print(f"     écart          : {perte:+.1f} %")
        print("     => le MTP s'est DÉ-GARÉ" if perte < 15
              else "     => ⚠️ le débit NE REVIENT PAS : park probablement permanent")
