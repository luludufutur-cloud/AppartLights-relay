#!/usr/bin/env python3
"""Relais AppartLights : transmet les reglages de lampes entre les joueurs d'une meme "salle".

- Une salle = un identifiant (hash SHA-256 envoye par le plugin, le serveur ne voit jamais le code en clair).
- Le serveur garde en memoire l'etat de la salle tant qu'au moins un joueur y est.
- Aucun nom de joueur, aucun log des echanges.

Lancer :  pip install websockets && python server.py   (port 8765, variable PORT pour changer)
Pour du wss:// public, le placer derriere un proxy TLS (Caddy / nginx), voir LISEZMOI.
"""
import asyncio
import json
import math
import os
import re
from http import HTTPStatus

import websockets

PORT = int(os.environ.get("PORT", "8765"))
HOST = os.environ.get("HOST", "0.0.0.0")
MAX_MSG = 64 * 1024
MAX_ROOM_CLIENTS = 30
MAX_KEYS = 500
MAX_LIGHTS = 200  # custom lights per room
ID_RE = re.compile(r"^[0-9a-f]{8,40}$")
ROOM_RE = re.compile(r"^[0-9a-f]{64}$")

rooms = {}  # id -> {"state": {key: setting}, "clients": set()}


def clamp(x, lo, hi):
    if not math.isfinite(x):
        raise ValueError("non finite number")
    return max(lo, min(hi, x))


def clean_setting(d):
    if not isinstance(d, dict):
        return None
    try:
        out = {
            "on": bool(d["on"]),
            "mult": clamp(float(d["mult"]), 0.0, 10.0),
            "useColor": bool(d["useColor"]),
            "r": clamp(float(d["r"]), 0.0, 1.0),
            "g": clamp(float(d["g"]), 0.0, 1.0),
            "b": clamp(float(d["b"]), 0.0, 1.0),
            "hide": bool(d.get("hide", False)),
            # Rainbow effect (the colour is computed from the clock on each client, so everyone sees the same thing).
            "rainbow": bool(d.get("rainbow", False)),
            "rperiod": clamp(float(d.get("rperiod", 10.0)), 1.0, 600.0),
            "rwave": clamp(float(d.get("rwave", 0.0)), 0.0, 1.0),
        }
        # Effet arc-en-ciel (optionnel) : champs ajoutes seulement s'il est actif, pour ne rien changer aux anciens clients.
        if d.get("fx"):
            out["fx"] = True
            out["fxPeriod"] = clamp(float(d.get("fxPeriod", 10.0)), 1.0, 600.0)
            out["fxWave"] = clamp(float(d.get("fxWave", 0.0)), 0.0, 1.0)
        return out
    except (KeyError, TypeError, ValueError):
        return None


def clean_light(d):
    """Custom light (position, rotation, look). Every number is bounded; anything odd drops the whole message."""
    if not isinstance(d, dict):
        return None
    try:
        name, home = d.get("name", "Light"), d.get("home", "")
        if not isinstance(name, str) or not isinstance(home, str) or len(home) > 60:
            return None
        shape = int(d["shape"])
        if shape not in (2, 3, 4, 5):
            return None
        return {
            "home": home,
            "name": name[:40],
            "on": bool(d.get("on", True)),
            "shape": shape,
            "x": clamp(float(d["x"]), -10000.0, 10000.0),
            "y": clamp(float(d["y"]), -10000.0, 10000.0),
            "z": clamp(float(d["z"]), -10000.0, 10000.0),
            "qx": clamp(float(d["qx"]), -1.0, 1.0),
            "qy": clamp(float(d["qy"]), -1.0, 1.0),
            "qz": clamp(float(d["qz"]), -1.0, 1.0),
            "qw": clamp(float(d["qw"]), -1.0, 1.0),
            "len": clamp(float(d["len"]), 0.01, 100.0),
            "r": clamp(float(d["r"]), 0.0, 1.0),
            "g": clamp(float(d["g"]), 0.0, 1.0),
            "b": clamp(float(d["b"]), 0.0, 1.0),
            "i": clamp(float(d["i"]), 0.0, 10.0),
            "range": clamp(float(d["range"]), 0.1, 200.0),
            "ft": int(clamp(float(d["ft"]), 0.0, 3.0)),
            "fo": clamp(float(d["fo"]), 0.0, 20.0),
            "rb": bool(d.get("rb", False)),
            "rp": clamp(float(d.get("rp", 10.0)), 1.0, 600.0),
            "rw": clamp(float(d.get("rw", 0.0)), 0.0, 1.0),
        }
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def clean_id(k):
    return k if isinstance(k, str) and ID_RE.match(k) else None


def clean_key(k):
    return k if isinstance(k, str) and 0 < len(k) <= 80 else None


async def send(ws, obj):
    try:
        await ws.send(json.dumps(obj, separators=(",", ":")))
    except websockets.ConnectionClosed:
        pass


async def broadcast(room, obj, skip=None):
    for c in list(room["clients"]):
        if c is not skip:
            await send(c, obj)


async def handler(ws):
    room_id = None
    room = None
    try:
        async for raw in ws:
            if isinstance(raw, bytes):
                continue
            try:
                msg = json.loads(raw)
                t = msg.get("t")
            except (ValueError, AttributeError):
                continue

            if t == "join" and room is None:
                rid = msg.get("room")
                if not isinstance(rid, str) or not ROOM_RE.match(rid):
                    await ws.close(1008, "salle invalide")
                    return
                r = rooms.setdefault(rid, {"state": {}, "lights": {}, "clients": set()})
                if len(r["clients"]) >= MAX_ROOM_CLIENTS:
                    await ws.close(1008, "salle pleine")
                    return
                room_id, room = rid, r
                room["clients"].add(ws)
                await send(ws, {"t": "state", "lamps": room["state"], "lights": room["lights"]})
                await broadcast(room, {"t": "peers", "n": len(room["clients"])})

            elif room is None:
                continue

            elif t == "set":
                key, s = clean_key(msg.get("key")), clean_setting(msg.get("s"))
                if key is None or s is None:
                    continue
                if key not in room["state"] and len(room["state"]) >= MAX_KEYS:
                    continue
                room["state"][key] = s
                await broadcast(room, {"t": "set", "key": key, "s": s}, skip=ws)

            elif t == "lset":
                lid, light = clean_id(msg.get("id")), clean_light(msg.get("l"))
                if lid is None or light is None:
                    continue
                if lid not in room["lights"] and len(room["lights"]) >= MAX_LIGHTS:
                    continue
                room["lights"][lid] = light
                await broadcast(room, {"t": "lset", "id": lid, "l": light}, skip=ws)

            elif t == "ldel":
                lid = clean_id(msg.get("id"))
                if lid is None:
                    continue
                room["lights"].pop(lid, None)
                await broadcast(room, {"t": "ldel", "id": lid}, skip=ws)

            elif t == "reset":
                key = clean_key(msg.get("key"))
                if key is None:
                    continue
                room["state"].pop(key, None)
                await broadcast(room, {"t": "reset", "key": key}, skip=ws)
    except websockets.ConnectionClosed:
        pass
    finally:
        if room is not None:
            room["clients"].discard(ws)
            if room["clients"]:
                await broadcast(room, {"t": "peers", "n": len(room["clients"])})
            else:
                rooms.pop(room_id, None)


async def process_request(connection, request):
    # Requete HTTP simple (sans Upgrade WebSocket) : reponse 200, utile pour le controle de sante d'un hebergeur.
    if request.headers.get("Upgrade", "").lower() != "websocket":
        return connection.respond(HTTPStatus.OK, "AppartLights relais OK\n")
    return None


async def main():
    async with websockets.serve(handler, HOST, PORT, max_size=MAX_MSG, ping_interval=20, ping_timeout=20,
                                process_request=process_request):
        print(f"AppartLights relais sur {HOST}:{PORT}")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
