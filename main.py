# -*- coding: utf-8 -*-
"""
Scout Clubs Pro v2 - Análise Profissional EA FC
Inspirado no app Scout Clubs original
- Abas: Visão, Jogadores, Comparar, Confrontos, Time Ideal, Agenda
- Formação tática visual com mapinha do campo
- MOM (Melhor da Partida) por jogo
- Gráficos circulares e de barras
- Cache JSON + sincronização com progresso em tempo real
"""

import os
import json
import sqlite3
import random
import asyncio
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Dict, List, Any
from contextlib import asynccontextmanager
from statistics import mean, pstdev

from fastapi import FastAPI, HTTPException, Query, Depends, Header, File, UploadFile
from pydantic import BaseModel
from typing import Optional
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.middleware.cors import CORSMiddleware

# ============================================================
# CONFIGURAÇÃO
# ============================================================

APP_NAME = "ClubScout Pro"

# Vercel só permite escrita temporária em /tmp
if os.getenv("VERCEL") == "1":
    DB_FILE = "/tmp/scout_clubs.db"
    JSON_CACHE = "/tmp/dados_clube.json"
    CLUB_JSON_DIR = "/tmp/dados_clubes"
else:
    DB_FILE = "scout_clubs.db"
    JSON_CACHE = "dados_clube.json"
    CLUB_JSON_DIR = "dados_clubes"

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "")
OPENAI_MODEL = os.getenv("OPENAI_MODEL", "gpt-4o-mini")
JWT_ALGORITHM = "HS256"
JWT_EXPIRE_DAYS = int(os.getenv("JWT_EXPIRE_DAYS", "7") or "7")
SUPABASE_LOGO_BUCKET = os.getenv("SUPABASE_LOGO_BUCKET", "club-logos").strip() or "club-logos"
MIN_RANKING_GAMES = 10
MIN_IDEAL_GAMES = 3
BR_TZ = timezone(timedelta(hours=-3))


def format_match_date_br(timestamp) -> str:
    try:
        ts = int(timestamp or 0)
    except Exception:
        ts = 0
    if not ts:
        return "—"
    return datetime.fromtimestamp(ts, timezone.utc).astimezone(BR_TZ).strftime("%d/%m/%Y")


def format_match_time_br(timestamp) -> str:
    try:
        ts = int(timestamp or 0)
    except Exception:
        ts = 0
    if not ts:
        return "--:--"
    return datetime.fromtimestamp(ts, timezone.utc).astimezone(BR_TZ).strftime("%H:%M")

def _env_float_local(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)) or default)
    except Exception:
        return default


def _env_bool_local(name: str, default: str = "0") -> bool:
    return str(os.getenv(name, default) or default).strip().lower() in ("1", "true", "yes", "on", "sim")


# Sync normal: use apenas matchTypes que a EA aceita em producao. Os outros valores
# ficam reservados para diagnostico, porque chamadas invalidas aumentam o risco de 400/403.
PRODUCTION_MATCH_TYPE_CANDIDATES = [
    "leagueMatch",
    "playoffMatch",
    "friendlyMatch",
]

DIAGNOSTIC_MATCH_TYPE_CANDIDATES = [
    "leagueMatch",
    "playoffMatch",
    "friendlyMatch",
    "friendlies",
    "friendly",
    "clubFriendly",
    "practiceMatch",
    "gameType9",
    "gameType13",
    "gameType15",
    "gameType16",
]

MATCH_TYPE_CANDIDATES = PRODUCTION_MATCH_TYPE_CANDIDATES
EA_SYNC_DELAY_SECONDS = max(0.0, _env_float_local("EA_SYNC_DELAY_SECONDS", 1.2))
EA_SYNC_JITTER_SECONDS = max(0.0, _env_float_local("EA_SYNC_JITTER_SECONDS", 0.6))
EA_STOP_ON_ACCESS_DENIED = not _env_bool_local("EA_IGNORE_ACCESS_DENIED", "0")

# ============================================================
# CLIENTE EA FC
# ============================================================

class EAFCClient:
    """Cliente para API do EA FC"""
    
    BASE_URL = "https://proclubs.ea.com/api/fc"
    
    def __init__(self):
        self.using_curl_cffi = False
        try:
            from curl_cffi import requests as cffi_requests
            # tenta varios browsers ate funcionar
            for impersonate in ["chrome120", "chrome110", "chrome116", "firefox133", "safari17_0"]:
                try:
                    self.session = cffi_requests.Session(impersonate=impersonate)
                    self.using_curl_cffi = True
                    print(f"[EA FC] Usando curl_cffi com {impersonate}")
                    break
                except Exception:
                    continue
            if not self.using_curl_cffi:
                raise ImportError
        except ImportError:
            import requests
            self.session = requests.Session()
            print("[EA FC] Usando requests simples (curl_cffi nao disponivel)")
        
        # Headers que funcionam com a API EA FC (testado em 2026)
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:109.0) Gecko/20100101 Firefox/112.0",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            "Accept-Encoding": "gzip, deflate, br",
            "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
            "Referer": "https://www.ea.com/",
            "Origin": "https://www.ea.com",
        })
    
    def _get(self, url: str, params: dict = None, timeout: int = 30):
        try:
            r = self.session.get(url, params=params, timeout=timeout)
            print(f"[EA FC] GET {url} {params} -> {r.status_code} ({len(r.text)} bytes)")
            if r.status_code == 200 and r.text:
                # mostra preview do retorno
                preview = r.text[:200].replace('\n', ' ')
                print(f"[EA FC]   preview: {preview}")
                try:
                    return r.json()
                except Exception as je:
                    print(f"[EA FC]   nao eh json: {je}")
                    return {}
            else:
                print(f"[EA FC]   body: {r.text[:300]}")
            return {
                "_ea_error": True,
                "status": r.status_code,
                "body": (r.text or "")[:500],
            }
        except Exception as e:
            print(f"[EA FC] Erro de conexao em {url}: {type(e).__name__}: {e}")
            return {
                "_ea_error": True,
                "status": 0,
                "body": f"{type(e).__name__}: {e}",
            }

    def _get_fresh(self, url: str, params: dict = None, timeout: int = 30):
        """GET com sessao nova. A rota de partidas da EA costuma falhar em serverless com sessao reaproveitada."""
        headers = dict(getattr(self.session, "headers", {}) or {})
        last_error = None
        impersonations = ["chrome120", "chrome116", "chrome110", "firefox133", "safari17_0"]
        try:
            from curl_cffi import requests as cffi_requests
            for impersonate in impersonations:
                try:
                    fresh = cffi_requests.Session(impersonate=impersonate)
                    fresh.headers.update(headers)
                    r = fresh.get(url, params=params, timeout=timeout)
                    print(f"[EA FC] FRESH {impersonate} GET {url} {params} -> {r.status_code} ({len(r.text)} bytes)")
                    if r.status_code == 200 and r.text:
                        preview = r.text[:200].replace('\n', ' ')
                        print(f"[EA FC]   fresh preview: {preview}")
                        try:
                            return r.json()
                        except Exception as je:
                            return {"_ea_error": True, "status": r.status_code, "body": f"JSON: {je} | {r.text[:300]}"}
                    last_error = {"status": r.status_code, "body": (r.text or "")[:500]}
                except Exception as e:
                    last_error = {"status": 0, "body": f"{type(e).__name__}: {e}"}
        except Exception as import_err:
            last_error = {"status": 0, "body": f"curl_cffi indisponivel: {import_err}"}

        try:
            import requests as simple_requests
            r = simple_requests.get(url, params=params, headers=headers, timeout=timeout)
            print(f"[EA FC] FRESH requests GET {url} {params} -> {r.status_code} ({len(r.text)} bytes)")
            if r.status_code == 200 and r.text:
                try:
                    return r.json()
                except Exception as je:
                    return {"_ea_error": True, "status": r.status_code, "body": f"JSON: {je} | {r.text[:300]}"}
            last_error = {"status": r.status_code, "body": (r.text or "")[:500]}
        except Exception as e:
            last_error = {"status": 0, "body": f"{type(e).__name__}: {e}"}

        return {
            "_ea_error": True,
            "status": (last_error or {}).get("status", 0),
            "body": (last_error or {}).get("body", "erro desconhecido"),
        }
    
    def search_club(self, club_name: str, platform: str = "common-gen5"):
        # Endpoint correto (EA mudou em 2025): allTimeLeaderboard/search
        url = f"{self.BASE_URL}/allTimeLeaderboard/search"
        # Tenta variacoes do nome e multiplas plataformas
        name_variants = _name_variants(club_name)
        if platform == "auto" or not platform:
            platforms = ["common-gen5", "common-gen4"]
        else:
            platforms = [platform]
        seen = set()
        for plat in platforms:
            for nm in name_variants:
                if not nm or (plat, nm) in seen:
                    continue
                seen.add((plat, nm))
                params = {"clubName": nm, "platform": plat}
                result = self._get(url, params)
                if result and isinstance(result, list) and len(result) > 0:
                    club = result[0]
                    # Nome esta em clubName ou clubInfo.name
                    cname = _fix_mojibake(club.get("clubName") or club.get("name") or (
                        club.get("clubInfo", {}).get("name") if isinstance(club.get("clubInfo"), dict) else None
                    ) or nm)
                    return {
                        "success": True,
                        "clubId": str(club.get("clubId")),
                        "name": cname,
                        "platform": plat,
                        "raw": club,
                    }
        return {"success": False}
    
    def club_info(self, club_id: str, platform: str = "common-gen5"):
        url = f"{self.BASE_URL}/clubs/info"
        params = {"clubIds": club_id, "platform": platform}
        return self._get(url, params)
    
    def overall_stats(self, club_id: str, platform: str = "common-gen5"):
        url = f"{self.BASE_URL}/clubs/overallStats"
        params = {"clubIds": club_id, "platform": platform}
        overall = self._get(url, params)
        # Junta a temporada atual (divisao, pontos, titulos) no mesmo registro do clube.
        try:
            seasonal = self.seasonal_stats(club_id, platform)
            if isinstance(overall, list) and overall and isinstance(overall[0], dict) and isinstance(seasonal, list) and seasonal and isinstance(seasonal[0], dict):
                for k, v in seasonal[0].items():
                    overall[0].setdefault(k, v)
        except Exception as e:
            print(f"[EA] Aviso seasonalStats: {type(e).__name__}: {e}")
        return overall

    def seasonal_stats(self, club_id: str, platform: str = "common-gen5"):
        url = f"{self.BASE_URL}/clubs/seasonalStats"
        params = {"clubIds": club_id, "platform": platform}
        return self._get(url, params)

    def members_detail(self, club_id: str, platform: str = "common-gen5"):
        url = f"{self.BASE_URL}/members/stats"
        params = {"clubId": club_id, "platform": platform}
        return self._get(url, params)

    def members(self, club_id: str, platform: str = "common-gen5"):
        url = f"{self.BASE_URL}/members/career/stats"
        params = {"clubId": club_id, "platform": platform}
        career = self._get(url, params)
        # members/stats traz overall, altura, nacionalidade, estilo, win rate e percentuais.
        try:
            detail = self.members_detail(club_id, platform)
            detail_members = detail.get("members") if isinstance(detail, dict) else None
            if isinstance(detail_members, list) and detail_members:
                if not isinstance(career, dict) or not isinstance(career.get("members"), list) or not career.get("members"):
                    return detail
                by_name = {str(m.get("name") or "").strip().lower(): m for m in detail_members if isinstance(m, dict)}
                for m in career["members"]:
                    extra = by_name.get(str(m.get("name") or "").strip().lower())
                    if extra:
                        for k, v in extra.items():
                            m.setdefault(k, v)
        except Exception as e:
            print(f"[EA] Aviso members/stats: {type(e).__name__}: {e}")
        return career
    
    def matches(self, club_id: str, match_type: str = "leagueMatch", platform: str = "common-gen5", max_count: int = 100):
        url = f"{self.BASE_URL}/clubs/matches"
        params = {
            "clubIds": club_id,
            "platform": platform,
            "maxResultCount": max_count,
        }
        if match_type:
            params["matchType"] = match_type
        return self._get_fresh(url, params)

# ============================================================
# BANCO DE DADOS
# ============================================================

def init_db():
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.executescript("""
        CREATE TABLE IF NOT EXISTS clubs (
            club_id TEXT PRIMARY KEY,
            name TEXT,
            platform TEXT,
            data TEXT,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS players (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            club_id TEXT,
            name TEXT,
            position TEXT,
            data TEXT,
            UNIQUE(club_id, name)
        );
        CREATE TABLE IF NOT EXISTS matches (
            match_id TEXT PRIMARY KEY,
            club_id TEXT,
            opponent TEXT,
            score TEXT,
            result TEXT,
            match_type TEXT,
            timestamp INTEGER,
            data TEXT
        );
        CREATE TABLE IF NOT EXISTS player_profiles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            club_id TEXT NOT NULL,
            player_name TEXT NOT NULL,
            manual_position TEXT,
            archetype TEXT,
            playstyles TEXT,
            notes TEXT,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(club_id, player_name)
        );
        CREATE TABLE IF NOT EXISTS agenda (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            opponent TEXT NOT NULL,
            match_date TEXT NOT NULL,
            match_time TEXT,
            match_type TEXT DEFAULT 'liga',
            location TEXT,
            notes TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)
    # Auto-migra: se ja existe DB antigo sem a coluna 'data', adiciona
    for table in ("clubs", "players", "matches"):
        try:
            c.execute(f"PRAGMA table_info({table})")
            cols = [row[1] for row in c.fetchall()]
            if cols and "data" not in cols:
                c.execute(f"ALTER TABLE {table} ADD COLUMN data TEXT")
                print(f"[DB] Migracao: coluna 'data' adicionada em '{table}'")
        except Exception as e:
            print(f"[DB] Aviso ao migrar {table}: {e}")
    try:
        c.execute("PRAGMA table_info(player_profiles)")
        profile_cols = [row[1] for row in c.fetchall()]
        if profile_cols and "playstyles" not in profile_cols:
            c.execute("ALTER TABLE player_profiles ADD COLUMN playstyles TEXT")
            print("[DB] Migracao: coluna 'playstyles' adicionada em 'player_profiles'")
    except Exception as e:
        print(f"[DB] Aviso ao migrar player_profiles: {e}")
    conn.commit()
    conn.close()


# ============================================================
# CACHE JSON
# ============================================================

def save_cache(data: dict):
    with open(JSON_CACHE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2, default=str)
    print(f"[CACHE] Dados salvos em {JSON_CACHE}")

def load_cache() -> Optional[dict]:
    if not Path(JSON_CACHE).exists():
        return None
    try:
        with open(JSON_CACHE, "r", encoding="utf-8") as f:
            return normalize_dashboard_text_fields(json.load(f))
    except Exception:
        return None





def _safe_json_name(value: str) -> str:
    clean = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in str(value or "club"))
    return clean.strip("_") or "club"


def club_json_path(club_id: str) -> Path:
    folder = Path(CLUB_JSON_DIR)
    folder.mkdir(parents=True, exist_ok=True)
    return folder / f"{_safe_json_name(club_id)}.json"


def load_club_json_history(club_id: str) -> Optional[dict]:
    try:
        path = club_json_path(club_id)
        if not path.exists():
            return None
        with open(path, "r", encoding="utf-8") as f:
            return normalize_dashboard_text_fields(json.load(f))
    except Exception as e:
        print(f"[CLUB JSON] Aviso ao ler historico do clube {club_id}: {e}")
        return None


def save_club_json_history(club_id: str, data: dict):
    try:
        path = club_json_path(club_id)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2, default=str)
        print(f"[CLUB JSON] Historico do clube salvo em {path}")
    except Exception as e:
        print(f"[CLUB JSON] Aviso ao salvar historico do clube {club_id}: {e}")

def _strip_accents(value: str) -> str:
    text = str(value or "")
    return "".join(ch for ch in unicodedata.normalize("NFKD", text) if not unicodedata.combining(ch))


def _fix_mojibake(value: str) -> str:
    """Corrige nomes que chegam/salvam com UTF-8 lido como latin1, inclusive histórico antigo."""
    text = str(value or "")
    if not text:
        return text

    replacements = {
        "Ã¡": "á", "ÃÁ": "Á", "Ã©": "é", "Ã‰": "É", "Ãª": "ê", "ÃŠ": "Ê",
        "Ã­": "í", "ÃÍ": "Í", "Ã³": "ó", "Ã“": "Ó", "Ã´": "ô", "Ã”": "Ô",
        "Ãº": "ú", "Ãš": "Ú", "Ã£": "ã", "Ãƒ": "Ã", "Ãµ": "õ", "Ã•": "Õ",
        "Ã§": "ç", "Ã‡": "Ç", "Âº": "º", "Âª": "ª", "Â&middot;": "&middot;", "Â": "",
        "â€“": "-", "â€”": "-", "â€˜": "'", "â€™": "'", "â€œ": '"', "â€": '"',
        "Ã�M": "ÉM", "Ã�S": "ÓS", "NÃ�O": "NÃO", "GANÃ�S": "GANÓS", "IRMÃ�OS": "IRMÃOS",
    }
    fixed = text
    for bad, good in replacements.items():
        fixed = fixed.replace(bad, good)

    if any(mark in fixed for mark in ("Ã", "Â", "â€", "�")):
        for enc in ("latin1", "cp1252"):
            try:
                decoded = fixed.encode(enc, errors="strict").decode("utf-8", errors="strict")
                if decoded and decoded.count("�") <= fixed.count("�") and len(decoded) >= max(2, len(fixed) * 0.5):
                    fixed = decoded
                    break
            except Exception:
                pass

    # Heurísticas para strings antigas onde o caractere acentuado já virou replacement char.
    fixed = fixed.replace("NINGU�M", "NINGUÉM").replace("NINGUÃ�M", "NINGUÉM")
    fixed = fixed.replace("PEGAN�S", "PEGANÓS").replace("PEGANÃ�S", "PEGANÓS")
    fixed = fixed.replace("IRM�OS", "IRMÃOS")
    return fixed



def normalize_match_text_fields(match: dict) -> dict:
    """Corrige mojibake em campos textuais de partidas já salvas."""
    if not isinstance(match, dict):
        return match
    out = dict(match)
    for key in ("opponent", "mom", "match_type", "match_type_raw", "score", "result", "date"):
        if key in out and isinstance(out.get(key), str):
            out[key] = _fix_mojibake(out.get(key))
    players = []
    for pr in out.get("players_ratings") or []:
        if isinstance(pr, dict):
            item = dict(pr)
            for key in ("name", "pos", "position"):
                if key in item and isinstance(item.get(key), str):
                    item[key] = _fix_mojibake(item.get(key))
            players.append(item)
        else:
            players.append(pr)
    if players:
        out["players_ratings"] = players
    opp_players = []
    for op in out.get("opponent_players") or []:
        if isinstance(op, dict):
            item = dict(op)
            if isinstance(item.get("name"), str):
                item["name"] = _fix_mojibake(item.get("name"))
            opp_players.append(item)
    if opp_players:
        out["opponent_players"] = opp_players
    return out


def normalize_dashboard_text_fields(data: dict) -> dict:
    """Normaliza textos vindos de cache/Supabase sem alterar a estrutura do dashboard."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    club = dict(out.get("club") or {})
    if isinstance(club.get("name"), str):
        club["name"] = _fix_mojibake(club.get("name"))
    if club:
        out["club"] = club

    out["matches"] = [normalize_match_text_fields(m) for m in (out.get("matches") or []) if isinstance(m, dict)]

    fixed_players = []
    for p in out.get("players") or []:
        if isinstance(p, dict):
            item = dict(p)
            for key in ("name", "position", "favorite_position"):
                if key in item and isinstance(item.get(key), str):
                    item[key] = _fix_mojibake(item.get(key))
            fixed_players.append(item)
    if fixed_players:
        out["players"] = fixed_players

    fixed_opponents = []
    for opp in out.get("opponents") or []:
        if isinstance(opp, dict):
            item = dict(opp)
            if isinstance(item.get("opponent"), str):
                item["opponent"] = _fix_mojibake(item.get("opponent"))
            fixed_opponents.append(item)
    if fixed_opponents:
        out["opponents"] = fixed_opponents

    return out
def _name_variants(value: str) -> List[str]:
    base = _fix_mojibake(str(value or "").strip())
    no_acc = _strip_accents(base)
    variants = [
        base, base.upper(), base.title(), base.lower(),
        no_acc, no_acc.upper(), no_acc.title(), no_acc.lower(),
        base.replace(" ", ""), no_acc.replace(" ", ""),
        base.replace(" SC", "").replace("SC", "").strip(),
        no_acc.replace(" SC", "").replace("SC", "").strip(),
    ]
    out = []
    seen = set()
    for item in variants:
        item = str(item or "").strip()
        key = item.lower()
        if item and key not in seen:
            seen.add(key)
            out.append(item)
    return out


def _norm_club_name(value: str) -> str:
    return " ".join(_strip_accents(_fix_mojibake(value)).strip().lower().split())


def _club_name_matches(wanted: str, candidate: str) -> bool:
    wanted = _norm_club_name(wanted)
    candidate = _norm_club_name(candidate)
    if not wanted or not candidate:
        return False
    return wanted == candidate or wanted in candidate or candidate in wanted


def fallback_search_from_local(club_name: str = "", platform: str = "auto") -> Optional[dict]:
    """Usa cache/SQLite somente quando o nome pedido bate com o clube salvo."""
    wanted = _norm_club_name(club_name)

    cache = load_cache() or {}
    club = cache.get("club") or {}
    if club.get("id"):
        cached_name = str(club.get("name") or "")
        if not wanted or _club_name_matches(wanted, cached_name):
            return {
                "success": True,
                "clubId": str(club.get("id")),
                "name": cached_name or club_name or "Clube em cache",
                "platform": club.get("platform") or (platform if platform != "auto" else "common-gen5"),
                "source": "cache",
            }

    try:
        conn = sqlite3.connect(DB_FILE)
        conn.row_factory = sqlite3.Row
        row = None
        if wanted:
            row = conn.execute(
                "SELECT club_id, name, platform FROM clubs WHERE lower(name)=? ORDER BY updated_at DESC LIMIT 1",
                (wanted,),
            ).fetchone()
            if row is None:
                row = conn.execute(
                    "SELECT club_id, name, platform FROM clubs WHERE lower(name) LIKE ? ORDER BY updated_at DESC LIMIT 1",
                    (f"%{wanted}%",),
                ).fetchone()
        elif not wanted:
            row = conn.execute("SELECT club_id, name, platform FROM clubs ORDER BY updated_at DESC LIMIT 1").fetchone()
        conn.close()
        if row and (not wanted or _club_name_matches(wanted, row["name"])):
            return {
                "success": True,
                "clubId": str(row["club_id"]),
                "name": row["name"] or club_name or "Clube salvo",
                "platform": row["platform"] or (platform if platform != "auto" else "common-gen5"),
                "source": "sqlite",
            }
    except Exception as e:
        print(f"[EA FC] Fallback local de clube falhou: {e}")

    return None


# ============================================================
# PROCESSAMENTO DE DADOS
# ============================================================

def calc_club_stats(overall_data, club_info_data, matches_list):
    """Calcula estat&iacute;sticas agregadas do clube"""
    stats = {
        "win_rate": 0, "goals_for": 0, "goals_against": 0, "goal_diff": 0,
        "wins": 0, "draws": 0, "losses": 0, "matches_played": 0,
        "goals_per_match": 0, "shots_per_match": 0, "clean_sheets": 0,
        "pass_pct": 0, "tackle_pct": 0, "best_streak": 0, "shooting": 0
    }
    
    if isinstance(overall_data, list) and overall_data:
        d = overall_data[0]
        stats["wins"] = int(d.get("wins", 0))
        stats["draws"] = int(d.get("ties", 0))
        stats["losses"] = int(d.get("losses", 0))
        stats["goals_for"] = int(d.get("goals", 0))
        stats["goals_against"] = int(d.get("goalsAgainst", 0))
        stats["matches_played"] = stats["wins"] + stats["draws"] + stats["losses"]
        if stats["matches_played"] > 0:
            stats["win_rate"] = round((stats["wins"] / stats["matches_played"]) * 100)
            stats["goals_per_match"] = round(stats["goals_for"] / stats["matches_played"], 1)
        stats["goal_diff"] = stats["goals_for"] - stats["goals_against"]
        # Dados da EA sobre o clube/temporada (None quando nao vierem)
        stats["ea_club"] = {
            "skill_rating": _opt_num(d, "skillRating"),
            "best_division": _opt_num(d, "bestDivision"),
            "current_division": _opt_num(d, "currentDivision"),
            "points": _opt_num(d, "points"),
            "ranking_points": _opt_num(d, "rankingPoints"),
            "promotions": _opt_num(d, "promotions"),
            "relegations": _opt_num(d, "relegations"),
            "holds": _opt_num(d, "holds"),
            "titles_won": _opt_num(d, "titlesWon"),
            "league_appearances": _opt_num(d, "leagueAppearances"),
            "seasons": _opt_num(d, "seasons"),
            "games_played_playoff": _opt_num(d, "gamesPlayedPlayoff"),
            "win_streak": _opt_num(d, "wstreak"),
            "unbeaten_streak": _opt_num(d, "unbeatenstreak"),
            "reputation_tier": _opt_num(d, "reputationtier"),
            "season_wins": _opt_num(d, "seasonWins"),
            "season_ties": _opt_num(d, "seasonTies"),
            "season_losses": _opt_num(d, "seasonLosses"),
            "prev_division": _opt_num(d, "prevDivision"),
            "prev_points": _opt_num(d, "prevPoints"),
            "cup_wins": _opt_num(d, "cupWins") if "cupWins" in d else None,
        }
    
    # Calcula melhor sequência e clean sheets das partidas
    if matches_list:
        streak = current_streak = 0
        for m in matches_list:
            if m.get("result") == "V":
                current_streak += 1
                streak = max(streak, current_streak)
                if m.get("goals_against", 0) == 0:
                    stats["clean_sheets"] += 1
            else:
                current_streak = 0
        stats["best_streak"] = streak
    
    return stats


def _ea_access_denied(raw) -> bool:
    if not isinstance(raw, dict) or not raw.get("_ea_error"):
        return False
    status = str(raw.get("status") or "").strip()
    body = str(raw.get("body") or "").lower()
    return status == "403" or "access denied" in body or "forbidden" in body


def fetch_all_match_types(ea_client, club_id, platform, max_count=100, diagnostic: Optional[bool] = None):
    """Busca partidas com matchTypes seguros; diagnostico completo somente quando habilitado."""
    all_matches_raw = []
    seen = set()
    debug = []
    diagnostic_mode = _env_bool_local("EA_DIAG_MATCHTYPES", "0") if diagnostic is None else bool(diagnostic)
    blocked_by_ea = False
    request_counts = []
    # A EA costuma oscilar/retornar 500 quando pedimos 200 resultados.
    # Comecar pelos limites mais estaveis evita "azedar" a sessao inteira.
    for n in (50, max_count, 100, 20):
        try:
            n = int(n)
        except Exception:
            continue
        if n > 0 and n not in request_counts:
            request_counts.append(n)

    def _match_preview(item):
        try:
            ts = int((item or {}).get("timestamp", 0) or 0)
        except Exception:
            ts = 0
        date = datetime.fromtimestamp(ts).strftime("%d/%m %H:%M") if ts else "sem data"
        clubs = (item or {}).get("clubs") if isinstance((item or {}).get("clubs"), dict) else {}
        opp_name = "?"
        for cid, cdata in clubs.items():
            if str(cid) == str(club_id) or not isinstance(cdata, dict):
                continue
            details = cdata.get("details") if isinstance(cdata.get("details"), dict) else {}
            opp_name = details.get("name") or cdata.get("name") or "?"
            break
        return {"timestamp": ts, "date": date, "opponent": _fix_mojibake(str(opp_name))}

    candidates = list(DIAGNOSTIC_MATCH_TYPE_CANDIDATES if diagnostic_mode else PRODUCTION_MATCH_TYPE_CANDIDATES)
    if diagnostic_mode:
        candidates.append(None)
    for match_type in candidates:
        label = match_type or "semMatchType"
        if blocked_by_ea:
            break
        entry = {
            "matchType": label,
            "requested": request_counts,
            "ok": False,
            "count": 0,
            "unique_added": 0,
            "duplicates": 0,
            "attempts": [],
            "latest": [],
            "error": None,
        }
        latest_seen = []
        for requested_count in request_counts:
            if blocked_by_ea:
                break
            attempt = {"requested": requested_count, "ok": False, "count": 0, "unique_added": 0, "duplicates": 0, "latest": [], "error": None}
            try:
                raw = ea_client.matches(club_id, match_type, platform, max_count=requested_count)
                if isinstance(raw, list):
                    attempt["ok"] = True
                    entry["ok"] = True
                    attempt["count"] = len(raw)
                    entry["count"] += len(raw)
                    previews = sorted((_match_preview(x) for x in raw if isinstance(x, dict)), key=lambda x: x.get("timestamp", 0), reverse=True)
                    attempt["latest"] = previews[:3]
                    latest_seen.extend(previews)
                    for idx, m in enumerate(raw):
                        if not isinstance(m, dict):
                            continue
                        match_id = str(m.get("matchId") or "").strip()
                        if not match_id:
                            match_id = f"{label}:{m.get('timestamp', '')}:{idx}:{json.dumps(m.get('clubs', {}), sort_keys=True)}"
                        if match_id in seen:
                            attempt["duplicates"] += 1
                            entry["duplicates"] += 1
                            continue
                        seen.add(match_id)
                        enriched = dict(m)
                        enriched["_origin"] = str(m.get("matchType") or label)
                        enriched["_requested_count"] = requested_count
                        all_matches_raw.append(enriched)
                        attempt["unique_added"] += 1
                        entry["unique_added"] += 1
                else:
                    if isinstance(raw, dict) and raw.get("_ea_error"):
                        body = str(raw.get("body") or "").replace("\n", " ")[:140]
                        attempt["error"] = f"EA status {raw.get('status')}: {body}"
                    else:
                        attempt["error"] = f"Retorno inesperado: {type(raw).__name__}"
                    if EA_STOP_ON_ACCESS_DENIED and _ea_access_denied(raw):
                        blocked_by_ea = True
                        entry["blocked"] = True
                        entry["error"] = attempt["error"] or "EA bloqueou a consulta"
                        print("[EA FC] Bloqueio 403/Access Denied detectado; interrompendo sync para evitar novas chamadas.")
            except Exception as e:
                attempt["error"] = f"{type(e).__name__}: {e}"
            entry["attempts"].append(attempt)
            if EA_SYNC_DELAY_SECONDS > 0:
                time.sleep(EA_SYNC_DELAY_SECONDS + random.uniform(0, EA_SYNC_JITTER_SECONDS))

        entry["latest"] = sorted(latest_seen, key=lambda x: x.get("timestamp", 0), reverse=True)[:5]
        errors = [a["error"] for a in entry["attempts"] if a.get("error")]
        if errors and not entry.get("error") and not entry["ok"]:
            entry["error"] = " | ".join(errors[:3])

        attempts_msg = ", ".join(f"{a['requested']}=>{a['count']} (+{a['unique_added']}, dup {a['duplicates']})" for a in entry["attempts"])
        latest_msg = "; ".join(f"{x.get('date')} vs {x.get('opponent')}" for x in entry.get("latest", [])[:3]) or "sem datas"
        print(f"[EA FC] matchType={label} attempts=[{attempts_msg}] unique_added={entry['unique_added']} duplicates={entry['duplicates']} latest=[{latest_msg}] error={entry['error']}")
        debug.append(entry)

    print(f"[EA FC] Total bruto unico apos dedupe: {len(all_matches_raw)}")
    return all_matches_raw, debug


def stable_match_id_for_storage(match: dict, club_id: str, index: int = 0) -> str:
    mid = str((match or {}).get("match_id") or (match or {}).get("matchId") or "").strip()
    if mid and mid.lower() not in ("none", "null", "undefined", "0"):
        return mid
    return (
        f"fallback:{club_id}:{(match or {}).get('timestamp', '')}:"
        f"{(match or {}).get('opponent', '')}:{(match or {}).get('score', '')}:"
        f"{(match or {}).get('match_type', '')}:{index}"
    )


def merge_match_lists_for_storage(club_id: str, *groups):
    merged = {}
    fallback_i = 0
    for group in groups:
        for item in group or []:
            if not isinstance(item, dict):
                continue
            item = normalize_match_text_fields(item)
            mid = stable_match_id_for_storage(item, club_id, fallback_i)
            if mid.startswith("fallback:"):
                fallback_i += 1
            current = merged.get(mid, {})
            merged[mid] = {**current, **item, "match_id": mid}
    return sorted(merged.values(), key=lambda x: int(x.get("timestamp", 0) or 0), reverse=True)


# ============================================================
# SUPABASE
# ============================================================

_SUPABASE_CLIENT = None


def _env_flag(name: str, default: str = "0") -> bool:
    return str(os.getenv(name, default)).strip().lower() in ("1", "true", "yes", "on")


def _safe_int(value, default: int = 0) -> int:
    try:
        if value is None or value == "":
            return default
        return int(float(value))
    except Exception:
        return default


def _safe_float(value, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except Exception:
        return default


PRE_ASSIST_KEYS = (
    "pre_assists",
    "preAssists",
    "preassists",
    "secondary_assists",
    "secondaryAssists",
    "hockey_assists",
    "hockeyAssists",
)

KEY_PASS_KEYS = (
    "key_passes",
    "keyPasses",
    "keypasses",
    "chances_created",
    "chancesCreated",
    "chance_created",
    "chanceCreated",
)


def _first_stat(data, keys, default=0):
    if not isinstance(data, dict):
        return default
    sources = [data]
    nested = data.get("data")
    if isinstance(nested, dict):
        sources.append(nested)
    for source in sources:
        lowered = {str(k).lower(): v for k, v in source.items()}
        for key in keys:
            if key in source and source.get(key) not in (None, ""):
                return source.get(key)
            low_key = str(key).lower()
            if low_key in lowered and lowered.get(low_key) not in (None, ""):
                return lowered.get(low_key)
    return default


def _now_iso() -> str:
    return datetime.now().isoformat()


def _supabase_chunks(rows, size: int = 500):
    for i in range(0, len(rows), size):
        yield rows[i:i + size]


def get_supabase():
    """Retorna cliente Supabase backend-only, ou None se nao estiver configurado."""
    global _SUPABASE_CLIENT
    if not _env_flag("USE_SUPABASE"):
        return None
    if _SUPABASE_CLIENT is not None:
        return _SUPABASE_CLIENT

    url = os.getenv("SUPABASE_URL", "").strip()
    key = os.getenv("SUPABASE_SERVICE_ROLE_KEY", "").strip()
    if not url or not key:
        print("[SUPABASE] USE_SUPABASE=1, mas SUPABASE_URL ou SERVICE_ROLE_KEY ausente")
        return None

    try:
        from supabase import create_client
        _SUPABASE_CLIENT = create_client(url, key)
        print("[SUPABASE] Cliente inicializado")
        return _SUPABASE_CLIENT
    except Exception as e:
        print(f"[SUPABASE] Falha ao inicializar cliente: {type(e).__name__}: {e}")
        return None


def save_club_supabase(club_data: dict):
    sb = get_supabase()
    if not sb or not club_data:
        return False
    club = club_data.get("club") or {}
    club_id = str(club.get("id") or "").strip()
    if not club_id:
        return False
    logo_url = str(club.get("logo_url") or club.get("image_url") or "").strip() or None
    logo_path = str(club.get("logo_path") or "").strip() or None
    logo_updated_at = club.get("logo_updated_at") or None
    if logo_url:
        club["logo_url"] = logo_url
        club["image_url"] = logo_url
    if logo_path:
        club["logo_path"] = logo_path
    if logo_updated_at:
        club["logo_updated_at"] = logo_updated_at
    row = {
        "club_id": club_id,
        "name": club.get("name") or club_data.get("name") or "Clube",
        "platform": club.get("platform") or "common-gen5",
        "data": club_data,
        "synced_at": club.get("synced_at") or _now_iso(),
        "logo_url": logo_url,
        "logo_path": logo_path,
        "logo_updated_at": logo_updated_at,
        "updated_at": _now_iso(),
    }
    try:
        sb.table("clubs").upsert(row, on_conflict="club_id").execute()
        print(f"[SUPABASE] Clube salvo: {club_id}")
        return True
    except Exception as e:
        msg = str(e).lower()
        if any(col in msg for col in ("logo_url", "logo_path", "logo_updated_at")):
            try:
                fallback = dict(row)
                fallback.pop("logo_url", None)
                fallback.pop("logo_path", None)
                fallback.pop("logo_updated_at", None)
                sb.table("clubs").upsert(fallback, on_conflict="club_id").execute()
                print(f"[SUPABASE] Clube salvo sem colunas de logo: {club_id}")
                return True
            except Exception as ee:
                print(f"[SUPABASE] Aviso ao salvar clube fallback {club_id}: {type(ee).__name__}: {ee}")
        print(f"[SUPABASE] Aviso ao salvar clube {club_id}: {type(e).__name__}: {e}")
        return False

def save_players_supabase(club_id: str, players: list):
    sb = get_supabase()
    if not sb or not club_id or not players:
        return 0
    rows = []
    for p in players or []:
        if not isinstance(p, dict) or not p.get("name"):
            continue
        rows.append({
            "club_id": str(club_id),
            "name": str(p.get("name") or ""),
            "position": p.get("position"),
            "games": _safe_int(p.get("games")),
            "rating": _safe_float(p.get("rating")),
            "goals": _safe_int(p.get("goals")),
            "assists": _safe_int(p.get("assists")),
            "shots": _safe_int(p.get("shots")),
            "passes_made": _safe_int(p.get("passes_made")),
            "pass_pct": _safe_float(p.get("pass_pct")),
            "tackles_made": _safe_int(p.get("tackles_made")),
            "tackle_pct": _safe_float(p.get("tackle_pct")),
            "mom": _safe_int(p.get("mom")),
            "goals_per_game": _safe_float(p.get("goals_per_game")),
            "assists_per_game": _safe_float(p.get("assists_per_game")),
            "data": p,
            "updated_at": _now_iso(),
        })
    saved = 0
    try:
        for chunk in _supabase_chunks(rows):
            sb.table("players").upsert(chunk, on_conflict="club_id,name").execute()
            saved += len(chunk)
        print(f"[SUPABASE] Jogadores salvos: {saved}")
    except Exception as e:
        print(f"[SUPABASE] Aviso ao salvar jogadores: {type(e).__name__}: {e}")
    return saved


def save_matches_supabase(club_id: str, matches: list):
    sb = get_supabase()
    if not sb or not club_id or not matches:
        return {"matches": 0, "match_players": 0}

    existing_flags = {}
    try:
        mids = [
            stable_match_id_for_storage(m, club_id, idx)
            for idx, m in enumerate(matches or [])
            if isinstance(m, dict)
        ]
        for chunk in _supabase_chunks(mids):
            if not chunk:
                continue
            resp = (
                sb.table("matches")
                .select("match_id,data")
                .eq("club_id", str(club_id))
                .in_("match_id", chunk)
                .execute()
            )
            for row in getattr(resp, "data", None) or []:
                data = row.get("data") if isinstance(row, dict) else None
                if isinstance(data, dict) and _is_ignored_match_py(data):
                    existing_flags[str(row.get("match_id"))] = {
                        "ignored": True,
                        "is_ignored": True,
                        "desconsiderada": True,
                        "manual_status": data.get("manual_status") or "desconsiderada",
                        "ignored_reason": data.get("ignored_reason") or "",
                        "ignored_by": data.get("ignored_by") or "",
                        "ignored_at": data.get("ignored_at"),
                    }
    except Exception as e:
        print(f"[SUPABASE] Aviso ao preservar status manual das partidas: {type(e).__name__}: {e}")

    match_rows = []
    player_rows = []
    for idx, m in enumerate(matches or []):
        if not isinstance(m, dict):
            continue
        mid = stable_match_id_for_storage(m, club_id, idx)
        m_payload = {**m, "match_id": mid}
        if mid in existing_flags:
            m_payload.update(existing_flags[mid])
        match_rows.append({
            "match_id": mid,
            "club_id": str(club_id),
            "opponent": m.get("opponent"),
            "score": m.get("score"),
            "goals_for": _safe_int(m.get("goals_for")),
            "goals_against": _safe_int(m.get("goals_against")),
            "result": m.get("result"),
            "match_type": m.get("match_type"),
            "match_type_raw": m.get("match_type_raw") or m.get("_origin"),
            "match_timestamp": _safe_int(m.get("timestamp")),
            "match_date": m.get("date"),
            "mom": m.get("mom"),
            "mom_rating": _safe_float(m.get("mom_rating")),
            "data": m_payload,
            "updated_at": _now_iso(),
        })
        for pr in m.get("players_ratings") or []:
            if not isinstance(pr, dict) or not pr.get("name"):
                continue
            player_rows.append({
                "match_id": mid,
                "club_id": str(club_id),
                "player_name": str(pr.get("name") or ""),
                "position": pr.get("pos") or pr.get("position"),
                "rating": _safe_float(pr.get("rating")),
                "sofi_rating": _safe_float(pr.get("sofi_rating", pr.get("rating"))),
                "goals": _safe_int(pr.get("goals")),
                "assists": _safe_int(pr.get("assists")),
                "shots": _safe_int(pr.get("shots")),
                "passes_made": _safe_int(pr.get("passes_made")),
                "pass_pct": _safe_float(pr.get("pass_pct")),
                "tackles_made": _safe_int(pr.get("tackles_made")),
                "tackle_pct": _safe_float(pr.get("tackle_pct")),
                "saves": _safe_int(pr.get("saves")),
                "clean_sheet": _safe_int(pr.get("clean_sheet")),
                "red": _safe_int(pr.get("red")),
                "mom": _safe_int(pr.get("mom")),
                "data": pr,
                "updated_at": _now_iso(),
            })

    saved_matches = 0
    saved_players = 0
    try:
        for chunk in _supabase_chunks(match_rows):
            sb.table("matches").upsert(chunk, on_conflict="match_id").execute()
            saved_matches += len(chunk)
        for chunk in _supabase_chunks(player_rows):
            sb.table("match_players").upsert(chunk, on_conflict="match_id,player_name").execute()
            saved_players += len(chunk)
        print(f"[SUPABASE] Partidas salvas: {saved_matches}; atuações: {saved_players}")
    except Exception as e:
        print(f"[SUPABASE] Aviso ao salvar partidas/atuações: {type(e).__name__}: {e}")
    return {"matches": saved_matches, "match_players": saved_players}


def load_matches_supabase(club_id: str, limit: int = 5000):
    sb = get_supabase()
    if not sb or not club_id:
        return []
    try:
        resp = (
            sb.table("matches")
            .select("data")
            .eq("club_id", str(club_id))
            .order("match_timestamp", desc=True)
            .limit(int(limit))
            .execute()
        )
        rows = getattr(resp, "data", None) or []
        out = []
        for row in rows:
            data = row.get("data") if isinstance(row, dict) else None
            if isinstance(data, dict):
                out.append(normalize_match_text_fields(data))
        print(f"[SUPABASE] Histórico carregado: {len(out)} partidas")
        return out
    except Exception as e:
        print(f"[SUPABASE] Aviso ao carregar partidas: {type(e).__name__}: {e}")
        return []


def log_sync_supabase(club_id: str, platform: str, status: str, total_matches: int = 0, new_matches: int = 0, message: str = "", debug: Any = None):
    sb = get_supabase()
    if not sb:
        return False
    try:
        sb.table("sync_logs").insert({
            "club_id": str(club_id) if club_id else None,
            "platform": platform,
            "status": status,
            "total_matches": _safe_int(total_matches),
            "new_matches": _safe_int(new_matches),
            "message": message,
            "debug": debug,
        }).execute()
        return True
    except Exception as e:
        print(f"[SUPABASE] Aviso ao registrar sync_log: {type(e).__name__}: {e}")
        return False


def load_latest_club_data_supabase(club_id: Optional[str] = None):
    sb = get_supabase()
    if not sb:
        return None
    try:
        try:
            q = sb.table("clubs").select("data,synced_at,updated_at,logo_url,logo_path,logo_updated_at")
            if club_id:
                q = q.eq("club_id", str(club_id))
            resp = q.order("synced_at", desc=True).limit(1).execute()
        except Exception as select_err:
            print(f"[SUPABASE] Aviso ao carregar colunas de logo: {type(select_err).__name__}: {select_err}")
            q = sb.table("clubs").select("data,synced_at,updated_at")
            if club_id:
                q = q.eq("club_id", str(club_id))
            resp = q.order("synced_at", desc=True).limit(1).execute()
        rows = getattr(resp, "data", None) or []
        if rows and isinstance(rows[0], dict) and isinstance(rows[0].get("data"), dict):
            row = rows[0]
            data = row["data"]
            club = data.setdefault("club", {})
            logo_url = str(row.get("logo_url") or club.get("logo_url") or club.get("image_url") or "").strip()
            if logo_url:
                club["logo_url"] = logo_url
                club["image_url"] = logo_url
            logo_path = str(row.get("logo_path") or club.get("logo_path") or "").strip()
            if logo_path:
                club["logo_path"] = logo_path
            logo_updated_at = row.get("logo_updated_at") or club.get("logo_updated_at")
            if logo_updated_at:
                club["logo_updated_at"] = logo_updated_at
            print("[SUPABASE] Dashboard carregado de clubs.data")
            return data
    except Exception as e:
        print(f"[SUPABASE] Aviso ao carregar club_data: {type(e).__name__}: {e}")
    return None

def existing_club_logo_meta(club_id: str) -> dict:
    """Busca metadados de logo ja salvos para preservar em novas sincronizacoes."""
    try:
        old = load_latest_club_data_supabase(str(club_id)) or {}
        club = old.get("club") if isinstance(old, dict) else {}
        if not isinstance(club, dict):
            club = {}
        logo_url = str(club.get("logo_url") or club.get("image_url") or "").strip()
        return {
            "logo_url": logo_url,
            "image_url": logo_url,
            "logo_path": str(club.get("logo_path") or "").strip(),
            "logo_updated_at": club.get("logo_updated_at"),
        }
    except Exception as e:
        print(f"[club-settings] Aviso ao carregar logo antigo: {e}")
        return {}


def existing_club_image_url(club_id: str) -> str:
    return str(existing_club_logo_meta(club_id).get("logo_url") or "").strip()


def preserve_club_settings(club_data: dict) -> dict:
    if not isinstance(club_data, dict):
        return club_data
    club = club_data.setdefault("club", {})
    club_id = str(club.get("id") or "").strip()
    if not club_id:
        return club_data
    meta = existing_club_logo_meta(club_id)
    logo_url = str(club.get("logo_url") or club.get("image_url") or meta.get("logo_url") or "").strip()
    if logo_url:
        club["logo_url"] = logo_url
        club["image_url"] = logo_url
    logo_path = str(club.get("logo_path") or meta.get("logo_path") or "").strip()
    if logo_path:
        club["logo_path"] = logo_path
    logo_updated_at = club.get("logo_updated_at") or meta.get("logo_updated_at")
    if logo_updated_at:
        club["logo_updated_at"] = logo_updated_at
    return club_data

def load_club_meta_supabase(club_id: str) -> dict:
    """Carrega nome/plataforma do clube salvo no Supabase para syncs automaticas."""
    sb = get_supabase()
    if not sb or not club_id:
        return {}
    try:
        resp = (
            sb.table("clubs")
            .select("club_id,name,platform,data,synced_at,updated_at")
            .eq("club_id", str(club_id))
            .limit(1)
            .execute()
        )
        rows = getattr(resp, "data", None) or []
        if not rows:
            return {}
        row = rows[0] or {}
        data = row.get("data") if isinstance(row.get("data"), dict) else {}
        club = data.get("club") if isinstance(data, dict) else {}
        return {
            "club_id": str(row.get("club_id") or club_id),
            "name": row.get("name") or club.get("name") or "Clube",
            "platform": row.get("platform") or club.get("platform") or "common-gen5",
            "data": data,
        }
    except Exception as e:
        print(f"[SUPABASE] Aviso ao carregar meta do clube: {type(e).__name__}: {e}")
        return {}


def load_admin_clubs_for_cron(limit: int = 10) -> List[dict]:
    """Lista clubes que tem pelo menos um admin ativo para sincronizacao automatica."""
    sb = get_supabase()
    if not sb:
        return []
    try:
        q = (
            sb.table("app_users")
            .select("club_id,clube,cargo,status,is_active")
            .eq("cargo", "admin")
            .eq("status", "ativo")
            .eq("is_active", True)
            .limit(int(limit))
        )
        resp = q.execute()
    except Exception as e:
        print(f"[SUPABASE] Aviso ao listar admins com status/is_active: {type(e).__name__}: {e}")
        try:
            resp = (
                sb.table("app_users")
                .select("club_id,clube,cargo")
                .eq("cargo", "admin")
                .limit(int(limit))
                .execute()
            )
        except Exception as ee:
            print(f"[SUPABASE] Aviso ao listar admins: {type(ee).__name__}: {ee}")
            return []

    rows = getattr(resp, "data", None) or []
    seen = set()
    clubs = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        club_id = str(row.get("club_id") or "").strip()
        if not club_id or club_id in seen:
            continue
        seen.add(club_id)
        meta = load_club_meta_supabase(club_id)
        clubs.append({
            "club_id": club_id,
            "clube": row.get("clube") or meta.get("name") or "Clube",
            "name": meta.get("name") or row.get("clube") or "Clube",
            "platform": meta.get("platform") or "common-gen5",
            "cached_data": meta.get("data") or {},
        })
    print(f"[CRON] Clubes com admin ativo encontrados: {len(clubs)}")
    return clubs


PLAYER_PROFILE_META_KEY = "__clubscout_profile_meta__"


def unpack_player_profile_notes(raw_notes):
    """Separa observacao livre de metadados internos sem exigir nova coluna."""
    ignored = False
    availability_today = None
    availability_date = None
    clean_notes = raw_notes
    if raw_notes:
        try:
            data = json.loads(raw_notes) if isinstance(raw_notes, str) else raw_notes
            if isinstance(data, dict) and data.get(PLAYER_PROFILE_META_KEY):
                ignored = bool(data.get("ignored"))
                availability_today = data.get("availability_today")
                availability_date = data.get("availability_date") or None
                clean_notes = data.get("notes") or None
        except Exception:
            pass
    return clean_notes, ignored, availability_today, availability_date


def pack_player_profile_notes(notes=None, ignored=False, availability_today=None, availability_date=None):
    clean_notes = str(notes or "").strip()
    if ignored or availability_today is not None or availability_date:
        return json.dumps({
            PLAYER_PROFILE_META_KEY: True,
            "ignored": bool(ignored),
            "availability_today": availability_today,
            "availability_date": availability_date,
            "notes": clean_notes,
        }, ensure_ascii=False)
    return clean_notes or None


def load_player_profiles_supabase(club_id: str) -> Dict[str, Dict[str, Any]]:
    sb = get_supabase()
    if not sb or not club_id:
        return {}
    try:
        resp = sb.table("player_profiles").select("player_name,manual_position,archetype,playstyles,notes").eq("club_id", str(club_id)).execute()
        rows = getattr(resp, "data", None) or []
        profiles = {}
        for r in rows:
            if not isinstance(r, dict) or not r.get("player_name"):
                continue
            clean_notes, ignored, availability_today, availability_date = unpack_player_profile_notes(r.get("notes"))
            profiles[r.get("player_name")] = {
                "manual_position": r.get("manual_position"),
                "archetype": r.get("archetype"),
                "playstyles": r.get("playstyles") or [],
                "notes": clean_notes,
                "ignored": ignored,
                "is_ignored": ignored,
                "availability_today": availability_today,
                "availability_date": availability_date,
            }
        return profiles
    except Exception as e:
        print(f"[SUPABASE] Aviso ao carregar player_profiles: {type(e).__name__}: {e}")
        return {}


def save_player_profile_supabase(club_id: str, player_name: str, manual_position=None, archetype=None, playstyles=None, notes=None, ignored=False, availability_today=None, availability_date=None):
    sb = get_supabase()
    if not sb or not club_id or not player_name:
        return False
    try:
        if manual_position or archetype or playstyles or notes or ignored or availability_today is not None or availability_date:
            sb.table("player_profiles").upsert({
                "club_id": str(club_id),
                "player_name": str(player_name),
                "manual_position": manual_position,
                "archetype": archetype,
                "playstyles": playstyles or [],
                "notes": pack_player_profile_notes(notes, ignored, availability_today, availability_date),
                "updated_at": _now_iso(),
            }, on_conflict="club_id,player_name").execute()
        else:
            sb.table("player_profiles").delete().eq("club_id", str(club_id)).eq("player_name", str(player_name)).execute()
        return True
    except Exception as e:
        print(f"[SUPABASE] Aviso ao salvar player_profile {player_name}: {type(e).__name__}: {e}")
        return False

# ============================================================
# AUTENTICACAO / APP USERS
# ============================================================

_pwd_context = None


class AuthRegisterPayload(BaseModel):
    nome: str
    usuario: str
    senha: str
    clube: str


class AuthLoginPayload(BaseModel):
    usuario: str
    senha: str
    clube: str


class AuthResetPayload(BaseModel):
    usuario: str
    senha_atual: Optional[str] = None
    nova_senha: Optional[str] = None
    clube: str
    novo_clube: Optional[str] = None


class AdminUserStatusPayload(BaseModel):
    is_active: Optional[bool] = None
    status: Optional[str] = None
    cargo: Optional[str] = None


class OwnerClubPayload(BaseModel):
    clube: Optional[str] = None
    club_id: Optional[str] = None
    platform: Optional[str] = "auto"


class ClubSettingsPayload(BaseModel):
    image_url: Optional[str] = None


class MatchIgnoredPayload(BaseModel):
    ignored: bool = False
    reason: Optional[str] = None


def _get_pwd_context():
    global _pwd_context
    if _pwd_context is None:
        try:
            from passlib.context import CryptContext
            _pwd_context = CryptContext(schemes=["bcrypt_sha256", "bcrypt"], deprecated="auto")
        except Exception as e:
            print(f"[AUTH] passlib/bcrypt indisponivel: {type(e).__name__}: {e}")
            raise HTTPException(500, "Dependencia de autenticacao ausente: passlib[bcrypt]")
    return _pwd_context


def _bcrypt_secret_bytes(senha: str) -> bytes:
    # bcrypt aceita no maximo 72 bytes; truncar evita erro em ambientes serverless.
    return str(senha or "").encode("utf-8")[:72]


def hash_password(senha: str) -> str:
    try:
        import bcrypt
        return bcrypt.hashpw(_bcrypt_secret_bytes(senha), bcrypt.gensalt()).decode("utf-8")
    except Exception as e:
        print(f"[AUTH] bcrypt direto indisponivel, usando passlib: {type(e).__name__}: {e}")
        return _get_pwd_context().hash(str(senha or ""))


def verify_password(senha: str, password_hash: str) -> bool:
    stored = str(password_hash or "")
    try:
        if stored.startswith(("$2a$", "$2b$", "$2y$")):
            import bcrypt
            return bool(bcrypt.checkpw(_bcrypt_secret_bytes(senha), stored.encode("utf-8")))
    except Exception as e:
        print(f"[AUTH] bcrypt direto falhou, tentando passlib: {type(e).__name__}: {e}")
    try:
        return _get_pwd_context().verify(str(senha or ""), stored)
    except Exception:
        return False


def _jwt_secret() -> str:
    secret = os.getenv("JWT_SECRET_KEY", "").strip()
    if not secret:
        print("[AUTH] JWT_SECRET_KEY ausente")
        raise HTTPException(500, "JWT_SECRET_KEY nao configurada no servidor")
    return secret


def create_access_token(data: dict):
    try:
        from jose import jwt
    except Exception as e:
        print(f"[AUTH] python-jose indisponivel: {type(e).__name__}: {e}")
        raise HTTPException(500, "Dependencia de autenticacao ausente: python-jose[cryptography]")
    payload = dict(data or {})
    expire = datetime.now(timezone.utc) + timedelta(days=JWT_EXPIRE_DAYS)
    payload.update({"exp": expire})
    return jwt.encode(payload, _jwt_secret(), algorithm=JWT_ALGORITHM)


def decode_access_token(token: str):
    try:
        from jose import JWTError, jwt
        return jwt.decode(str(token or ""), _jwt_secret(), algorithms=[JWT_ALGORITHM])
    except Exception as e:
        print(f"[AUTH] Token invalido: {type(e).__name__}: {e}")
        raise HTTPException(401, "Token invalido ou expirado")


def _public_user(row: dict) -> dict:
    if not isinstance(row, dict):
        return {}
    return {
        "id": str(row.get("id") or ""),
        "nome": row.get("nome") or "",
        "usuario": row.get("usuario") or "",
        "club_id": str(row.get("club_id") or ""),
        "clube": row.get("clube") or "",
        "cargo": str(row.get("cargo") or "jogador").strip().lower(),
        "status": row.get("status") or "ativo",
        "is_active": bool(row.get("is_active", True)),
    }



def _supabase_missing_column_error(exc: Exception, column: str) -> bool:
    msg = str(exc).lower()
    return "pgrst204" in msg and column.lower() in msg and "column" in msg


def _insert_app_user_supabase(sb, row: dict):
    payload = dict(row or {})
    try:
        return sb.table("app_users").insert(payload).execute()
    except Exception as e:
        if _supabase_missing_column_error(e, "status") and "status" in payload:
            print("[AUTH] Coluna app_users.status ausente; salvando sem status")
            payload.pop("status", None)
            try:
                return sb.table("app_users").insert(payload).execute()
            except Exception as e2:
                e = e2
        if _supabase_missing_column_error(e, "is_active") and "is_active" in payload:
            print("[AUTH] Coluna app_users.is_active ausente; salvando sem is_active")
            payload.pop("is_active", None)
            return sb.table("app_users").insert(payload).execute()
        raise
def _get_app_user_by_usuario(usuario: str, club_id: Optional[str] = None):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado para autenticacao")
    usuario_norm = str(usuario or "").strip().lower()
    try:
        q = sb.table("app_users").select("*").ilike("usuario", usuario_norm)
        if club_id:
            q = q.eq("club_id", str(club_id))
        resp = q.limit(1).execute()
        rows = getattr(resp, "data", None) or []
        return rows[0] if rows else None
    except Exception as e:
        print(f"[AUTH] Erro buscando usuario: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao consultar usuario")



def _get_app_users_by_usuario(usuario: str):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado para autenticacao")
    usuario_norm = str(usuario or "").strip().lower()
    try:
        resp = sb.table("app_users").select("*").ilike("usuario", usuario_norm).execute()
        return getattr(resp, "data", None) or []
    except Exception as e:
        print(f"[AUTH] Erro buscando usuarios por login: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao consultar usuario")
def _get_app_user_by_id(user_id: str):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado para autenticacao")
    try:
        resp = sb.table("app_users").select("*").eq("id", str(user_id or "")).limit(1).execute()
        rows = getattr(resp, "data", None) or []
        return rows[0] if rows else None
    except Exception as e:
        print(f"[AUTH] Erro buscando usuario por id: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao consultar usuario")


def _sibling_club_ids(club_id: str) -> List[str]:
    """IDs de todos os clubes com o mesmo nome (ex.: clube recriado/duplicado na EA)."""
    club_id = str(club_id or "").strip()
    ids = [club_id] if club_id else []
    sb = get_supabase()
    if not sb or not club_id:
        return ids
    try:
        nomes = set()
        for tabela, col in (("clubs", "name"), ("allowed_clubs", "clube")):
            resp = sb.table(tabela).select(col).eq("club_id", club_id).limit(1).execute()
            for r in getattr(resp, "data", None) or []:
                if r.get(col):
                    nomes.add(_norm_club_name(r.get(col)))
        users = sb.table("app_users").select("clube").eq("club_id", club_id).limit(1).execute()
        for r in getattr(users, "data", None) or []:
            if r.get("clube"):
                nomes.add(_norm_club_name(r.get("clube")))
        nomes.discard("")
        if not nomes:
            return ids
        for tabela, col in (("clubs", "name"), ("allowed_clubs", "clube")):
            resp = sb.table(tabela).select(f"club_id,{col}").execute()
            for r in getattr(resp, "data", None) or []:
                cid = str(r.get("club_id") or "").strip()
                if cid and cid not in ids and _norm_club_name(r.get(col) or "") in nomes:
                    ids.append(cid)
    except Exception as e:
        print(f"[AUTH] Aviso ao buscar IDs irmaos do clube {club_id}: {type(e).__name__}: {e}")
    return ids


def _club_name_for_id(club_id) -> str:
    """Nome oficial do clube (tabela clubs/allowed_clubs) pelo ID."""
    sb = get_supabase()
    cid = str(club_id or "").strip()
    if not sb or not cid:
        return ""
    for tabela, col in (("clubs", "name"), ("allowed_clubs", "clube")):
        try:
            resp = sb.table(tabela).select(col).eq("club_id", cid).limit(1).execute()
            rows = getattr(resp, "data", None) or []
            if rows and rows[0].get(col):
                return str(rows[0].get(col))
        except Exception as e:
            print(f"[AUTH] Aviso ao ler nome do clube {cid} em {tabela}: {type(e).__name__}: {e}")
    return ""


# Clubes que trocaram de nome/ID na virada de edicao do jogo (nome antigo -> nome atual).
# Ex.: no FC 26 o clube era "Desagregados FC"; no FC 27 virou "Desagregados ES".
# Para adicionar outros, use a variavel de ambiente CLUB_NAME_LINKS="antigo=atual;outro antigo=outro atual".
DEFAULT_CLUB_NAME_LINKS = {"desagregados fc": "desagregados es"}


def _club_name_links() -> Dict[str, str]:
    links = {_norm_club_name(k): _norm_club_name(v) for k, v in DEFAULT_CLUB_NAME_LINKS.items()}
    for pair in str(os.getenv("CLUB_NAME_LINKS", "") or "").split(";"):
        if "=" in pair:
            old, new = pair.split("=", 1)
            if _norm_club_name(old) and _norm_club_name(new):
                links[_norm_club_name(old)] = _norm_club_name(new)
    return links


def _linked_club_ids(club_id: str) -> List[str]:
    """IDs de clubes com outro nome ligados a este (ex.: clube da edicao anterior do jogo)."""
    club_id = str(club_id or "").strip()
    sb = get_supabase()
    if not sb or not club_id:
        return []
    try:
        nome = _norm_club_name(_club_name_for_id(club_id))
        if not nome:
            return []
        links = _club_name_links()
        ligados = {old for old, new in links.items() if new == nome}
        if nome in links:
            ligados.add(links[nome])
        ligados.discard(nome)
        if not ligados:
            return []
        ids = []
        for tabela, col in (("clubs", "name"), ("allowed_clubs", "clube")):
            resp = sb.table(tabela).select(f"club_id,{col}").execute()
            for r in getattr(resp, "data", None) or []:
                cid = str(r.get("club_id") or "").strip()
                if cid and cid != club_id and cid not in ids and _norm_club_name(r.get(col) or "") in ligados:
                    ids.append(cid)
        return ids
    except Exception as e:
        print(f"[DASHBOARD] Aviso ao buscar clubes ligados a {club_id}: {type(e).__name__}: {e}")
        return []


def club_id_with_admin(club_id: str) -> str:
    """Retorna o ID (o proprio ou de um clube duplicado com o mesmo nome) que tem admin ativo."""
    for cid in _sibling_club_ids(club_id):
        if _club_has_admin_single(cid):
            return cid
    return ""


def club_has_admin(club_id: str) -> bool:
    return bool(club_id_with_admin(club_id))


def _move_user_to_club(row: dict, new_club_id: str) -> dict:
    """Move o cadastro do jogador para o ID principal do clube (onde estao o admin e as partidas)."""
    sb = get_supabase()
    if not sb or not row.get("id") or not new_club_id:
        return row
    try:
        if _get_app_user_by_usuario(row.get("usuario") or "", new_club_id):
            return row
        sb.table("app_users").update({"club_id": str(new_club_id), "updated_at": _now_iso()}).eq("id", row["id"]).execute()
        print(f"[AUTH] Usuario {row.get('usuario')} movido do clube {row.get('club_id')} para {new_club_id}")
        return {**row, "club_id": str(new_club_id)}
    except Exception as e:
        print(f"[AUTH] Aviso ao mover usuario para clube principal: {type(e).__name__}: {e}")
        return row


def _club_has_admin_single(club_id: str) -> bool:
    sb = get_supabase()
    if not sb or not club_id:
        return False
    try:
        q = (
            sb.table("app_users")
            .select("id")
            .eq("club_id", str(club_id))
            .eq("cargo", "admin")
            .eq("status", "ativo")
            .eq("is_active", True)
            .limit(1)
        )
        resp = q.execute()
        rows = getattr(resp, "data", None) or []
        return bool(rows)
    except Exception as e:
        if _supabase_missing_column_error(e, "status") or _supabase_missing_column_error(e, "is_active"):
            try:
                print("[AUTH] app_users sem status/is_active; verificando admin apenas por club_id+cargo")
                resp = (
                    sb.table("app_users")
                    .select("id")
                    .eq("club_id", str(club_id))
                    .eq("cargo", "admin")
                    .limit(1)
                    .execute()
                )
                rows = getattr(resp, "data", None) or []
                return bool(rows)
            except Exception as e2:
                print(f"[AUTH] Aviso ao verificar admin fallback do clube {club_id}: {type(e2).__name__}: {e2}")
                return False
        print(f"[AUTH] Aviso ao verificar admin do clube {club_id}: {type(e).__name__}: {e}")
        return False


def _extract_token(authorization: Optional[str] = None, access_token: Optional[str] = None) -> str:
    if authorization and authorization.lower().startswith("bearer "):
        return authorization.split(" ", 1)[1].strip()
    if access_token:
        return str(access_token).strip()
    raise HTTPException(401, "Token de acesso ausente")


def get_current_user(authorization: Optional[str] = Header(None), access_token: Optional[str] = Query(None)):
    token = _extract_token(authorization, access_token)
    payload = decode_access_token(token)
    user_id = payload.get("sub")
    if not user_id:
        raise HTTPException(401, "Token sem usuario")
    row = _get_app_user_by_id(str(user_id))
    if not row:
        raise HTTPException(401, "Usuario nao encontrado")
    if not bool(row.get("is_active", True)):
        raise HTTPException(403, "Conta inativa")
    status_value = row.get("status") or "ativo"
    if status_value == "bloqueado":
        raise HTTPException(403, "Conta bloqueada")
    if status_value == "pendente":
        raise HTTPException(403, "Conta pendente de liberacao")
    return _public_user(row)


def require_admin(current_user: dict = Depends(get_current_user)):
    if str((current_user or {}).get("cargo") or "").strip().lower() != "admin":
        raise HTTPException(403, "Apenas administradores podem executar esta acao")
    return current_user


def require_owner_admin(current_user: dict = Depends(require_admin)):
    usuario = str((current_user or {}).get("usuario") or "").strip().lower()
    if usuario not in ("sennasant33", "sennasant"):
        raise HTTPException(403, "Apenas o login master pode acessar esta tela")
    return current_user


def set_match_ignored(match_id: str, payload: MatchIgnoredPayload, current_user: dict = Depends(require_admin)):
    club_id = str((current_user or {}).get("club_id") or "").strip()
    if not club_id:
        raise HTTPException(400, "Clube do usuario nao identificado")
    sid = str(match_id or "").strip()
    if not sid:
        raise HTTPException(400, "ID da partida invalido")

    sb = get_supabase()
    match_data = None
    if sb:
        try:
            resp = (
                sb.table("matches")
                .select("data")
                .eq("club_id", club_id)
                .eq("match_id", sid)
                .limit(1)
                .execute()
            )
            rows = getattr(resp, "data", None) or []
            if rows and isinstance(rows[0], dict) and isinstance(rows[0].get("data"), dict):
                match_data = {**rows[0]["data"]}
        except Exception as e:
            print(f"[SUPABASE] Aviso ao carregar partida {sid}: {type(e).__name__}: {e}")

    cache = load_cache()
    if not match_data and cache and str(cache.get("club", {}).get("id") or "") == club_id:
        for cm in cache.get("matches") or []:
            if not isinstance(cm, dict):
                continue
            cmid = str(cm.get("match_id") or cm.get("matchId") or stable_match_id_for_storage(cm, club_id, 0))
            if cmid == sid:
                match_data = {**cm, "match_id": sid}
                break
    if not match_data:
        raise HTTPException(404, "Partida nao encontrada")

    ignored = bool(payload.ignored)
    match_data["match_id"] = sid
    match_data["ignored"] = ignored
    match_data["is_ignored"] = ignored
    match_data["desconsiderada"] = ignored
    match_data["manual_status"] = "desconsiderada" if ignored else "valida"
    match_data["ignored_reason"] = (payload.reason or "").strip()
    match_data["ignored_by"] = current_user.get("usuario") or current_user.get("nome") or ""
    match_data["ignored_at"] = _now_iso() if ignored else None

    if sb:
        try:
            sb.table("matches").update({"data": match_data, "updated_at": _now_iso()}).eq("club_id", club_id).eq("match_id", sid).execute()
        except Exception as e:
            print(f"[SUPABASE] Erro ao atualizar status da partida {sid}: {type(e).__name__}: {e}")
            raise HTTPException(500, "Erro ao salvar status da partida")

    if cache and str(cache.get("club", {}).get("id") or "") == club_id:
        updated_matches = []
        found = False
        for cm in cache.get("matches") or []:
            if not isinstance(cm, dict):
                updated_matches.append(cm)
                continue
            cmid = str(cm.get("match_id") or cm.get("matchId") or stable_match_id_for_storage(cm, club_id, 0))
            if cmid == sid:
                updated_matches.append(match_data)
                found = True
            else:
                updated_matches.append(cm)
        if found:
            cache["matches"] = updated_matches
            save_cache(cache)

    return {"success": True, "ignored": ignored, "match": match_data}



def resolve_club_for_auth(clube: str, platform: str = "auto") -> dict:
    """Resolve nome do clube para club_id usando EA e fallbacks locais/Supabase."""
    name = str(clube or "").strip()
    if not name:
        raise HTTPException(400, "Nome do clube obrigatorio")
    search = ea_client.search_club(name, platform or "auto")
    if not search.get("success"):
        search = fallback_search_from_local(name, platform or "auto") or {"success": False}
    if not search.get("success"):
        sb = get_supabase()
        if sb:
            try:
                resp = sb.table("clubs").select("club_id,name,platform").ilike("name", f"%{name}%").limit(1).execute()
                rows = getattr(resp, "data", None) or []
                if rows:
                    row = rows[0]
                    search = {
                        "success": True,
                        "clubId": str(row.get("club_id")),
                        "name": row.get("name") or name,
                        "platform": row.get("platform") or "common-gen5",
                    }
            except Exception as e:
                print(f"[AUTH] Aviso ao buscar clube no Supabase: {type(e).__name__}: {e}")
    if not search.get("success"):
        raise HTTPException(404, "Clube nao encontrado pelo nome informado")
    return {
        "club_id": str(search.get("clubId") or "").strip(),
        "clube": search.get("name") or name,
        "platform": search.get("platform") or "common-gen5",
    }
def owner_club_is_allowed(club_id: str) -> bool:
    sb = get_supabase()
    if not sb or not club_id:
        return False
    try:
        resp = sb.table("allowed_clubs").select("club_id").eq("club_id", str(club_id)).limit(1).execute()
        return bool(getattr(resp, "data", None) or [])
    except Exception as e:
        print(f"[OWNER] Aviso ao verificar clube liberado {club_id}: {type(e).__name__}: {e}")
        return False


def list_allowed_clubs_supabase():
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    try:
        clubs_resp = sb.table("clubs").select("club_id,name,platform,created_at,updated_at").order("name", desc=False).execute()
        allowed_resp = sb.table("allowed_clubs").select("club_id,clube,platform,created_at,updated_at").execute()
        clubs = getattr(clubs_resp, "data", None) or []
        allowed = getattr(allowed_resp, "data", None) or []
        allowed_by_id = {str(c.get("club_id")): c for c in allowed if c.get("club_id")}
        merged = []
        seen = set()
        for c in clubs:
            cid = str(c.get("club_id") or "")
            if not cid:
                continue
            a = allowed_by_id.get(cid, {})
            seen.add(cid)
            merged.append({
                "club_id": cid,
                "clube": a.get("clube") or c.get("name") or "Clube",
                "platform": a.get("platform") or c.get("platform") or "common-gen5",
                "created_at": a.get("created_at") or c.get("created_at"),
                "updated_at": a.get("updated_at") or c.get("updated_at"),
                "allowed": bool(a),
            })
        for cid, a in allowed_by_id.items():
            if cid in seen:
                continue
            merged.append({
                "club_id": cid,
                "clube": a.get("clube") or "Clube",
                "platform": a.get("platform") or "common-gen5",
                "created_at": a.get("created_at"),
                "updated_at": a.get("updated_at"),
                "allowed": True,
            })
        return sorted(merged, key=lambda x: (str(x.get("clube") or "").lower(), str(x.get("club_id") or "")))
    except Exception as e:
        print(f"[OWNER] Erro listando clubes cadastrados/liberados: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao listar clubes. Confira se as tabelas clubs e allowed_clubs existem.")

def _assert_same_club(current_user: dict, club_id: str):
    user_club = str((current_user or {}).get("club_id") or "")
    if user_club and str(club_id or "") and user_club != str(club_id):
        raise HTTPException(403, "Usuario nao pertence a este clube")
    return True
def summarize_matches_by_type(matches):
    resumo = {"liga": 0, "copa": 0, "amistoso": 0, "desconhecido": 0}
    for m in matches or []:
        mt = m.get("match_type") or "desconhecido"
        if mt not in resumo:
            resumo[mt] = 0
        resumo[mt] += 1
    return resumo


def _opt_num(d: dict, *keys, as_float: bool = False):
    """Valor numerico do primeiro campo presente (sem diferenciar maiusculas); None se a EA nao mandou."""
    if not isinstance(d, dict):
        return None
    lower = {str(k).lower(): v for k, v in d.items()}
    for k in keys:
        v = d.get(k, lower.get(str(k).lower()))
        if v is None or v == "":
            continue
        try:
            f = float(v)
            return round(f, 2) if as_float else int(f)
        except (TypeError, ValueError):
            continue
    return None


def _player_match_extras(pdata: dict) -> dict:
    """Campos extras por jogador na partida. None = a EA nao enviou (mostrar N/D)."""
    attrs = str(pdata.get("vproattr") or "").strip()
    return {
        "goals_conceded": _opt_num(pdata, "goalsconceded"),
        "clean_sheet_gk": _opt_num(pdata, "cleansheetsgk"),
        "clean_sheet_def": _opt_num(pdata, "cleansheetsdef"),
        "seconds_played": _opt_num(pdata, "realtimegame"),
        "seconds_idle": _opt_num(pdata, "realtimeidle"),
        "ea_score": _opt_num(pdata, "SCORE", "score", as_float=True),
        "player_won": _opt_num(pdata, "wins"),
        "player_lost": _opt_num(pdata, "losses"),
        "user_result": _opt_num(pdata, "userResult"),
        "vproattr": attrs or None,
        "vpro_hack": _opt_num(pdata, "vprohackreason"),
    }


_TEAM_AGG_KEYS = (
    ("shots", "shots"), ("passes_made", "passesmade"), ("pass_attempts", "passattempts"),
    ("tackles_made", "tacklesmade"), ("tackle_attempts", "tackleattempts"), ("saves", "saves"),
    ("red", "redcards"), ("goals", "goals"), ("assists", "assists"),
)


def _team_aggregate(m: dict, club_id) -> Optional[dict]:
    agg = ((m.get("aggregate") or {}) if isinstance(m, dict) else {}).get(str(club_id)) if club_id else None
    if not isinstance(agg, dict):
        return None
    out = {}
    for name, key in _TEAM_AGG_KEYS:
        v = _opt_num(agg, key)
        if v is not None:
            out[name] = v
    if out.get("pass_attempts"):
        out["pass_pct"] = round(out.get("passes_made", 0) / out["pass_attempts"] * 100, 1)
    if out.get("tackle_attempts"):
        out["tackle_pct"] = round(out.get("tackles_made", 0) / out["tackle_attempts"] * 100, 1)
    return out or None


def _match_team_extras(m: dict, our: dict, opp: dict, our_club_id, opp_id) -> dict:
    opp_details = (opp or {}).get("details") or {}
    dnf = _opt_num(our or {}, "winnerByDnf")
    if dnf is None:
        dnf = _opt_num(opp or {}, "winnerByDnf")
    return {
        "winner_by_dnf": dnf,
        "team_stats": _team_aggregate(m, our_club_id),
        "opponent_team_stats": _team_aggregate(m, opp_id),
        "opponent_region_id": opp_details.get("regionId"),
        "opponent_team_id": opp_details.get("teamId"),
        "opponent_crest_asset_id": ((opp_details.get("customKit") or {}).get("crestAssetId")),
        "game_number": _opt_num(our or {}, "gameNumber"),
    }


def parse_matches(matches_raw, our_club_id):
    """Processa lista de partidas"""
    result = []
    if not isinstance(matches_raw, list):
        return result
    
    for m in matches_raw:
        try:
            clubs = m.get("clubs", {})
            our = clubs.get(str(our_club_id), {})
            opp_id = next((k for k in clubs.keys() if k != str(our_club_id)), None)
            opp = clubs.get(opp_id, {}) if opp_id else {}
            
            our_goals = int(our.get("goals", 0))
            opp_goals = int(opp.get("goals", 0))
            
            if our_goals > opp_goals: result_str = "V"
            elif our_goals < opp_goals: result_str = "D"
            else: result_str = "E"
            
            # Detecta tipo de partida (liga / copa / amistoso)
            raw_match_type = str(m.get("matchType") or "").lower()
            origin = str(m.get("_origin") or "").lower()
            type_probe = f"{raw_match_type} {origin}"
            if "playoff" in type_probe:
                match_type_label = "copa"
            elif (
                "friendly" in type_probe
                or "friendlies" in type_probe
                or "amist" in type_probe
                or "gametype9" in type_probe
                or "gametype13" in type_probe
                or "gametype15" in type_probe
                or "gametype16" in type_probe
            ):
                match_type_label = "amistoso"
            elif "league" in type_probe or "liga" in type_probe:
                match_type_label = "liga"
            else:
                match_type_label = origin or "desconhecido"

            # Encontra MOM e enriquece estatisticas por jogador
            players = m.get("players", {}).get(str(our_club_id), {})
            mom = None
            mom_rating = 0.0
            players_with_ratings = []
            for pid, pdata in players.items():
                rating = float(pdata.get("rating", 0) or 0)
                player_name = pdata.get("playername", "Unknown")
                p_goals = int(float(pdata.get("goals", 0) or 0))
                p_assists = int(float(pdata.get("assists", 0) or 0))
                p_pre_assists = _safe_int(_first_stat(pdata, PRE_ASSIST_KEYS))
                p_key_passes = _safe_int(_first_stat(pdata, KEY_PASS_KEYS))
                p_shots = int(float(pdata.get("shots", 0) or 0))
                p_passes_made = int(float(pdata.get("passesmade", pdata.get("passesMade", 0)) or 0))
                p_pass_att = int(float(pdata.get("passattempts", pdata.get("passAttempts", 0)) or 0))
                p_tackles = int(float(pdata.get("tacklesmade", pdata.get("tacklesMade", 0)) or 0))
                p_tackle_att = int(float(pdata.get("tackleattempts", pdata.get("tackleAttempts", 0)) or 0))
                p_interceptions = int(float(_first_stat(pdata, ("interceptions", "interceptionsMade", "interception")) or 0))
                p_saves = int(float(pdata.get("saves", 0) or 0))
                p_cleansheets = int(float(pdata.get("cleansheetsany", pdata.get("cleanSheets", 0)) or 0))
                p_red = int(float(pdata.get("redcards", 0) or 0))
                p_mom_flag = int(float(pdata.get("mom", 0) or 0))
                p_pos = pdata.get("pos", "?")
                p_extra = _player_match_extras(pdata)

                pass_pct = round((p_passes_made / max(p_pass_att, 1)) * 100, 1) if p_pass_att else 0
                tackle_pct = round((p_tackles / max(p_tackle_att, 1)) * 100, 1) if p_tackle_att else 0

                # Nota sofisticada: combina rating + impacto + posicao
                # Base: rating EA. Bonus por gol, assist, MOM, defesa solida.
                sofi = rating
                if p_pos.lower() in ("goalkeeper", "gk"):
                    sofi += min(p_saves * 0.05, 1.5)  # ate +1.5 por defesas
                    if p_cleansheets:
                        sofi += 0.5
                    if opp_goals >= 4:
                        sofi -= 0.4
                elif p_pos.lower() in ("defender", "cb", "lb", "rb"):
                    sofi += p_tackles * 0.04
                    if p_cleansheets:
                        sofi += 0.6
                    if opp_goals >= 4:
                        sofi -= 0.3
                    sofi += p_assists * 0.3 + p_goals * 0.5
                elif p_pos.lower() in ("midfielder", "cm", "cdm", "cam", "lm", "rm"):
                    sofi += p_assists * 0.5 + p_goals * 0.5
                    if pass_pct >= 80:
                        sofi += 0.3
                    sofi += p_tackles * 0.02
                else:  # forward / st / lw / rw
                    sofi += p_goals * 0.7 + p_assists * 0.4
                    if p_shots >= 5 and p_goals == 0:
                        sofi -= 0.2
                # Modificadores globais
                if result_str == "V":
                    sofi += 0.15
                elif result_str == "D":
                    sofi -= 0.15
                if p_red:
                    sofi -= 1.0
                if p_mom_flag:
                    sofi += 0.3
                # Limita 0-10
                sofi = max(0.0, min(10.0, sofi))

                players_with_ratings.append({
                    "name": player_name,
                    "rating": round(rating, 2),
                    "sofi_rating": round(sofi, 2),
                    "pos": p_pos,
                    "goals": p_goals,
                    "assists": p_assists,
                    "goal_involvements": p_goals + p_assists,
                    "pre_assists": p_pre_assists,
                    "key_passes": p_key_passes,
                    "shots": p_shots,
                    "passes_made": p_passes_made,
                    "pass_pct": pass_pct,
                    "tackles_made": p_tackles,
                    "tackle_attempts": p_tackle_att,
                    "tackle_pct": tackle_pct,
                    "interceptions": p_interceptions,
                    "saves": p_saves,
                    "clean_sheet": p_cleansheets,
                    "red": p_red,
                    "mom": p_mom_flag,
                    **p_extra,
                })
                if rating > mom_rating:
                    mom_rating = rating
                    mom = player_name
            
            # Usuarios (gamertags) do time adversario nesta partida
            opponent_players = []
            opp_players_raw = (m.get("players", {}) or {}).get(str(opp_id), {}) if opp_id else {}
            if isinstance(opp_players_raw, dict):
                for _opid, opdata in opp_players_raw.items():
                    if not isinstance(opdata, dict):
                        continue
                    opponent_players.append({
                        "name": _fix_mojibake(str(opdata.get("playername") or "Unknown")),
                        "pos": opdata.get("pos", "?"),
                        "rating": round(float(opdata.get("rating", 0) or 0), 2),
                        "goals": int(float(opdata.get("goals", 0) or 0)),
                        "assists": int(float(opdata.get("assists", 0) or 0)),
                        "mom": int(float(opdata.get("mom", 0) or 0)),
                        "red": int(float(opdata.get("redcards", 0) or 0)),
                        "saves": int(float(opdata.get("saves", 0) or 0)),
                    })
            opponent_players.sort(key=lambda x: x["rating"], reverse=True)

            # Quem saiu antes do fim (tempo em campo bem menor que o de quem jogou mais)
            max_secs = max([p.get("seconds_played") or 0 for p in players_with_ratings] or [0])
            for p in players_with_ratings:
                secs = p.get("seconds_played")
                p["left_early"] = 1 if (max_secs >= 600 and secs is not None and secs < max_secs * 0.75) else 0
            match_extras = _match_team_extras(m, our, opp, our_club_id, opp_id)

            timestamp = int(m.get("timestamp", 0))
            date_str = format_match_date_br(timestamp)
            opponent_name = _fix_mojibake(opp.get("details", {}).get("name", "Adversário"))
            raw_match_id = str(m.get("matchId") or m.get("matchid") or m.get("id") or "").strip()
            if not raw_match_id or raw_match_id.lower() in ("none", "null", "undefined", "0"):
                # Algumas respostas da EA nao trazem matchId. Sem esse ID estavel,
                # o SQLite substitui jogos diferentes e o historico parece diminuir.
                raw_match_id = (
                    f"{our_club_id}:{timestamp}:{opp_id or opponent_name}:"
                    f"{our_goals}-{opp_goals}:{m.get('_origin', '')}"
                )
            
            result.append({
                "match_id": raw_match_id,
                "opponent": opponent_name,
                "score": f"{our_goals}-{opp_goals}",
                "goals_for": our_goals,
                "goals_against": opp_goals,
                "result": result_str,
                "match_type": match_type_label,
                "match_type_raw": raw_match_type or origin,
                "date": date_str,
                "time": format_match_time_br(timestamp),
                "timestamp": timestamp,
                "mom": mom,
                "mom_rating": round(mom_rating, 1),
                "players_ratings": sorted(players_with_ratings, key=lambda x: x["sofi_rating"], reverse=True),
                "opponent_club_id": str(opp_id) if opp_id else None,
                "opponent_players": opponent_players,
                **match_extras,
            })
        except Exception as e:
            print(f"[parse_matches] Erro: {e}")
    
    return sorted(result, key=lambda x: x.get("timestamp", 0), reverse=True)


def parse_players(members_data):
    """Processa dados dos jogadores.

    A API de members/career/stats do EA FC traz totais de jogos/gols/assist/MOM,
    mas em muitos retornos nao envia chutes, passes ou desarmes. Nesses casos a
    UI deve mostrar N/D, nao zero, para nao fingir uma estatistica inexistente.
    """
    if not members_data or "members" not in members_data:
        return []
    
    players = []
    for m in members_data.get("members", []):
        lower_m = {str(k).lower(): v for k, v in m.items()}

        def gv(*keys, default=0):
            for key in keys:
                if key in m:
                    return m.get(key)
                lk = str(key).lower()
                if lk in lower_m:
                    return lower_m.get(lk)
            return default

        def has_any(*keys):
            return any((key in m) or (str(key).lower() in lower_m) for key in keys)

        gp = int(float(gv("gamesPlayed", "gamesplayed", default=0) or 0))
        if gp == 0:
            continue
        
        goals = int(float(gv("goals", default=0) or 0))
        assists = int(float(gv("assists", default=0) or 0))
        pre_assists = _safe_int(_first_stat(m, PRE_ASSIST_KEYS))
        key_passes = _safe_int(_first_stat(m, KEY_PASS_KEYS))
        goal_involvements = goals + assists
        has_shot_stats = has_any("shots", "totalShots", "shotAttempts")
        has_pass_stats = has_any("passesMade", "passesmade", "passAttempts", "passattempts")
        has_tackle_stats = has_any("tacklesMade", "tacklesmade", "tackleAttempts", "tackleattempts")
        passes_made = int(float(gv("passesMade", "passesmade", default=0) or 0))
        pass_attempts = int(float(gv("passAttempts", "passattempts", default=0) or 0))
        tackles_made = int(float(gv("tacklesMade", "tacklesmade", default=0) or 0))
        tackle_attempts = int(float(gv("tackleAttempts", "tackleattempts", default=0) or 0))
        rating = float(gv("ratingAve", "ratingave", default=0) or 0)
        mom = int(float(gv("manOfTheMatch", "manofthematch", "mom", default=0) or 0))
        shots = int(float(gv("shots", "totalShots", "shotAttempts", default=0) or 0))
        pos = gv("favoritePosition", "favoriteposition", default="?")
        
        players.append({
            "name": gv("name", default="Unknown"),
            "position": pos,
            "games": gp,
            "rating": round(rating, 2),
            "goals": goals,
            "assists": assists,
            "goal_involvements": goal_involvements,
            "goal_involvements_per_game": round(goal_involvements / gp, 2),
            "pre_assists": pre_assists,
            "key_passes": key_passes,
            "shots": shots if has_shot_stats else None,
            "passes_made": passes_made if has_pass_stats else None,
            "pass_pct": round((passes_made / max(pass_attempts, 1)) * 100, 1) if has_pass_stats and pass_attempts else _opt_num(m, "passSuccessRate", as_float=True),
            "tackles_made": tackles_made if has_tackle_stats else None,
            "tackle_pct": round((tackles_made / max(tackle_attempts, 1)) * 100, 1) if has_tackle_stats and tackle_attempts else _opt_num(m, "tackleSuccessRate", as_float=True),
            "mom": mom,
            "goals_per_game": round(goals / gp, 2),
            "assists_per_game": round(assists / gp, 2),
            "pre_assists_per_game": round(pre_assists / gp, 2),
            "key_passes_per_game": round(key_passes / gp, 2),
            "has_shot_stats": has_shot_stats,
            "has_pass_stats": has_pass_stats,
            "has_tackle_stats": has_tackle_stats,
            # Perfil do pro e totais de carreira vindos de members/stats (None quando a EA nao manda)
            "pro_name": gv("proName", default=None),
            "pro_overall": _opt_num(m, "proOverall"),
            "pro_height": _opt_num(m, "proHeight"),
            "pro_nationality": gv("proNationality", default=None),
            "pro_style": gv("proStyle", default=None),
            "pro_pos": gv("proPos", default=None),
            "career_win_rate": _opt_num(m, "winRate", as_float=True),
            "career_shot_success": _opt_num(m, "shotSuccessRate", as_float=True),
            "career_pass_success": _opt_num(m, "passSuccessRate", as_float=True),
            "career_tackle_success": _opt_num(m, "tackleSuccessRate", as_float=True),
            "career_clean_sheets_gk": _opt_num(m, "cleanSheetsGK"),
            "career_clean_sheets_def": _opt_num(m, "cleanSheetsDef"),
            "career_red_cards": _opt_num(m, "redCards"),
            "career_prev_goals": _opt_num(m, "prevGoals"),
            "recent_goals": [g for g in (_opt_num(m, f"prevGoals{i}") for i in range(1, 11)) if g is not None] or None,
        })
    
    return sorted(players, key=lambda x: x["rating"], reverse=True)

def calc_opponent_avg(matches_list):
    """Calcula média de gols por adversário"""
    by_opp = {}
    for m in matches_list:
        opp = m["opponent"]
        if opp not in by_opp:
            by_opp[opp] = {"games": 0, "gf": 0, "ga": 0}
        by_opp[opp]["games"] += 1
        by_opp[opp]["gf"] += m["goals_for"]
        by_opp[opp]["ga"] += m["goals_against"]
    
    result = []
    for opp, d in by_opp.items():
        result.append({
            "opponent": opp,
            "games": d["games"],
            "avg_gf": round(d["gf"] / d["games"], 1),
            "avg_ga": round(d["ga"] / d["games"], 1)
        })
    return sorted(result, key=lambda x: x["avg_gf"], reverse=True)[:10]


def apply_player_profiles_to_players(players_list, club_id: Optional[str] = None):
    """Aplica cadastro manual salvo sem apagar estatisticas vindas da EA/cache."""
    profiles = load_player_profiles(club_id) if club_id else load_player_profiles()
    out = []
    for p in players_list or []:
        if not isinstance(p, dict):
            continue
        item = dict(p)
        prof = profiles.get(str(item.get("name", "")), {}) or {}
        if prof.get("ignored") or prof.get("is_ignored"):
            item["ignored"] = True
            item["is_ignored"] = True
            item["profile_ignored"] = True
        manual_position = prof.get("manual_position")
        if manual_position:
            item["position"] = manual_position
            item["manual_position"] = manual_position
            item["position_source"] = "cadastro admin"
        if prof.get("archetype"):
            item["archetype"] = prof.get("archetype")
        if prof.get("playstyles"):
            item["playstyles"] = prof.get("playstyles")
        out.append(item)
    return out

def has_complete_player_profile(player: dict) -> bool:
    """Jogador elegivel para Time Ideal: cadastro manual completo + jogos suficientes."""
    if not isinstance(player, dict):
        return False
    if player.get("ignored") or player.get("is_ignored") or player.get("profile_ignored"):
        return False
    return (
        bool(str(player.get("manual_position") or "").strip())
        and bool(str(player.get("archetype") or "").strip())
        and bool(player.get("playstyles") or [])
        and int(player.get("games") or 0) >= MIN_IDEAL_GAMES
    )

def build_ideal_team(players_list, formation="3-5-2"):
    """Monta 11 ideal por formacao, funcao e melhor encaixe disponivel."""
    players_list = [
        p for p in (players_list or [])
        if isinstance(p, dict) and not (p.get("ignored") or p.get("is_ignored") or p.get("profile_ignored"))
    ]
    formation_slots = {
        "3-5-2": ["GK", "LCB", "CB", "RCB", "LM", "LCM", "CM", "RCM", "RM", "LST", "RST"],
        "3-4-3": ["GK", "LCB", "CB", "RCB", "LM", "LCM", "RCM", "RM", "LW", "ST", "RW"],
        "3-4-1-2": ["GK", "LCB", "CB", "RCB", "LM", "LCM", "RCM", "RM", "CAM", "LST", "RST"],
        "3-1-4-2": ["GK", "LCB", "CB", "RCB", "CDM", "LM", "LCM", "RCM", "RM", "LST", "RST"],
        "3-4-2-1": ["GK", "LCB", "CB", "RCB", "LM", "LCM", "RCM", "RM", "LF", "RF", "ST"],
        "4-3-3": ["GK", "LB", "LCB", "RCB", "RB", "LCM", "CM", "RCM", "LW", "ST", "RW"],
        "4-3-3 Defensivo": ["GK", "LB", "LCB", "RCB", "RB", "CDM", "LCM", "RCM", "LW", "ST", "RW"],
        "4-3-3 Ofensivo": ["GK", "LB", "LCB", "RCB", "RB", "LCM", "RCM", "CAM", "LW", "ST", "RW"],
        "4-3-2-1": ["GK", "LB", "LCB", "RCB", "RB", "LCM", "CM", "RCM", "LF", "RF", "ST"],
        "4-4-2": ["GK", "LB", "LCB", "RCB", "RB", "LM", "LCM", "RCM", "RM", "LST", "RST"],
        "4-1-4-1": ["GK", "LB", "LCB", "RCB", "RB", "CDM", "LM", "LCM", "RCM", "RM", "ST"],
        "4-5-1": ["GK", "LB", "LCB", "RCB", "RB", "LM", "LCM", "CM", "RCM", "RM", "ST"],
        "4-2-3-1": ["GK", "LB", "LCB", "RCB", "RB", "LDM", "RDM", "LAM", "CAM", "RAM", "ST"],
        "4-2-2-2": ["GK", "LB", "LCB", "RCB", "RB", "LDM", "RDM", "LAM", "RAM", "LST", "RST"],
        "4-1-2-1-2": ["GK", "LB", "LCB", "RCB", "RB", "CDM", "LCM", "RCM", "CAM", "LST", "RST"],
        "4-2-4": ["GK", "LB", "LCB", "RCB", "RB", "LDM", "RDM", "LW", "LST", "RST", "RW"],
        "5-3-2": ["GK", "LWB", "LCB", "CB", "RCB", "RWB", "LCM", "CM", "RCM", "LST", "RST"],
        "5-2-3": ["GK", "LWB", "LCB", "CB", "RCB", "RWB", "LCM", "RCM", "LW", "ST", "RW"],
        "5-2-1-2": ["GK", "LWB", "LCB", "CB", "RCB", "RWB", "LDM", "RDM", "CAM", "LST", "RST"],
        "5-4-1": ["GK", "LWB", "LCB", "CB", "RCB", "RWB", "LM", "LCM", "RCM", "RM", "ST"],
    }
    slot_descriptions = {
        "GK": "Goleiro - protege a meta e inicia a saida de bola.",
        "LB": "Lateral esquerdo - amplitude, cobertura e apoio pela esquerda.",
        "RB": "Lateral direito - amplitude, cobertura e apoio pela direita.",
        "LWB": "Ala esquerdo - corredor inteiro, apoio ofensivo e recomposicao.",
        "RWB": "Ala direito - corredor inteiro, apoio ofensivo e recomposicao.",
        "LCB": "Zagueiro pela esquerda - cobertura e primeira construcao.",
        "CB": "Zagueiro central - lidera a linha defensiva.",
        "RCB": "Zagueiro pela direita - cobertura e duelos laterais.",
        "CDM": "Volante - protege a defesa e organiza a saida.",
        "LDM": "Volante esquerdo - equilibrio, cobertura e passe curto.",
        "RDM": "Volante direito - equilibrio, cobertura e pressao.",
        "LCM": "Meia central esquerdo - conexao, apoio e chegada.",
        "CM": "Meia central - dita ritmo e liga defesa/ataque.",
        "RCM": "Meia central direito - conexao, apoio e chegada.",
        "LM": "Meia/ala esquerdo - amplitude e criacao pelo lado.",
        "RM": "Meia/ala direito - amplitude e criacao pelo lado.",
        "CAM": "Meia ofensivo - cria chances entre linhas.",
        "LAM": "Meia ofensivo esquerdo - corta para dentro e cria.",
        "RAM": "Meia ofensivo direito - corta para dentro e cria.",
        "LW": "Ponta esquerda - profundidade e finalizacao pelo lado.",
        "RW": "Ponta direita - profundidade e finalizacao pelo lado.",
        "LF": "Atacante/ponta interior esquerdo - ataca meia-lua e profundidade.",
        "RF": "Atacante/ponta interior direito - ataca meia-lua e profundidade.",
        "ST": "Centroavante - referencia, gols e ataque a area.",
        "LST": "Atacante esquerdo - ataca espacos e combina por dentro.",
        "RST": "Atacante direito - ataca espacos e combina por dentro.",
    }
    slot_coords = {
        "GK": (50, 92), "LB": (18, 76), "LWB": (14, 68), "LCB": (35, 78), "CB": (50, 80), "RCB": (65, 78), "RB": (82, 76), "RWB": (86, 68),
        "CDM": (50, 64), "LDM": (40, 64), "RDM": (60, 64), "LCM": (36, 52), "CM": (50, 50), "RCM": (64, 52), "LM": (18, 48), "RM": (82, 48),
        "LAM": (34, 34), "CAM": (50, 34), "RAM": (66, 34), "LW": (24, 22), "RW": (76, 22), "LF": (38, 24), "RF": (62, 24), "ST": (50, 16), "LST": (42, 16), "RST": (58, 16),
    }
    family_by_position = {
        "goalkeeper": "GK", "gk": "GK",
        "defender": "DEF", "cb": "DEF", "lb": "DEF", "rb": "DEF", "lwb": "DEF", "rwb": "DEF",
        "midfielder": "MID", "cm": "MID", "cdm": "MID", "cam": "MID", "lm": "MID", "rm": "MID",
        "forward": "FWD", "st": "FWD", "cf": "FWD", "lw": "FWD", "rw": "FWD", "lf": "FWD", "rf": "FWD",
    }
    preferred = {
        "GK": ["GK"],
        "LB": ["DEF", "MID"], "RB": ["DEF", "MID"], "LWB": ["DEF", "MID"], "RWB": ["DEF", "MID"], "LCB": ["DEF"], "CB": ["DEF"], "RCB": ["DEF"],
        "CDM": ["MID", "DEF"], "LDM": ["MID", "DEF"], "RDM": ["MID", "DEF"], "LCM": ["MID"], "CM": ["MID"], "RCM": ["MID"], "LM": ["MID", "FWD"], "RM": ["MID", "FWD"],
        "CAM": ["MID", "FWD"], "LAM": ["MID", "FWD"], "RAM": ["MID", "FWD"], "LW": ["FWD", "MID"], "RW": ["FWD", "MID"], "LF": ["FWD", "MID"], "RF": ["FWD", "MID"], "ST": ["FWD"], "LST": ["FWD"], "RST": ["FWD"],
    }
    def n(value, default=0.0):
        try:
            if value is None or value == "":
                return default
            return float(value)
        except Exception:
            return default

    role_bonus = {
        "GK": lambda p: n(p.get("rating")) * 10,
        "DEF": lambda p: n(p.get("rating")) * 10 + n(p.get("tackle_pct")) * 0.08 + n(p.get("mom")) * 0.05,
        "MID": lambda p: n(p.get("rating")) * 10 + n(p.get("assists_per_game")) * 4 + n(p.get("pass_pct")) * 0.05,
        "FWD": lambda p: n(p.get("rating")) * 10 + n(p.get("goals_per_game")) * 5 + n(p.get("assists_per_game")) * 2,
    }

    slots = formation_slots.get(formation, formation_slots["3-5-2"])
    pool = []
    for p in players_list or []:
        if not has_complete_player_profile(p):
            continue
        fam = family_by_position.get(str(p.get("position", "")).lower(), "MID")
        pool.append({**p, "family": fam})
    pool.sort(key=lambda p: float(p.get("rating", 0) or 0), reverse=True)

    team = []
    used = set()
    for slot in slots:
        wanted = preferred.get(slot, ["MID"])
        best = None
        best_score = -999
        for p in pool:
            if p.get("name") in used:
                continue
            fam = p.get("family", "MID")
            fit_bonus = 18 if fam == wanted[0] else 9 if fam in wanted else -12
            score = role_bonus.get(wanted[0], role_bonus["MID"])(p) + fit_bonus
            if score > best_score:
                best_score = score
                best = p
        if best:
            used.add(best.get("name"))
            x, y = slot_coords.get(slot, (50, 50))
            fit = "natural" if best.get("family") == wanted[0] else "adaptado" if best.get("family") in wanted else "improvisado"
            team.append({
                **best,
                "field_pos": slot,
                "role": slot,
                "role_description": slot_descriptions.get(slot, slot),
                "fit": fit,
                "x": x,
                "y": y,
                "selection_score": round(best_score, 1),
            })

    return {
        "formation": formation,
        "formation_name": f"Formacao {formation}",
        "slots": slots,
        "players": team,
        "missing_slots": [s for s in slots if not any(p.get("role") == s for p in team)],
        "available_formations": list(formation_slots.keys()),
    }

# ============================================================
# FASTAPI APP
# ============================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield

app = FastAPI(title=APP_NAME, lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

ea_client = EAFCClient()

app.post("/api/matches/{match_id}/ignored")(set_match_ignored)


# ============================================================
# ROTAS API
# ============================================================

@app.get("/health")
def health():
    return {"status": "ok", "app": APP_NAME}



@app.post("/api/auth/register")
def auth_register(payload: AuthRegisterPayload):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado para autenticacao")

    nome = str(payload.nome or "").strip()
    usuario = str(payload.usuario or "").strip().lower()
    senha = str(payload.senha or "").strip()
    clube_informado = str(payload.clube or "").strip()

    if not nome or not usuario or not senha or not clube_informado:
        raise HTTPException(400, "Nome, usuario, senha e clube sao obrigatorios")
    if len(senha) < 6:
        raise HTTPException(400, "A senha deve ter pelo menos 6 caracteres")

    resolved = resolve_club_for_auth(clube_informado)
    club_id = resolved["club_id"]
    clube = resolved["clube"]
    if not owner_club_is_allowed(club_id):
        raise HTTPException(403, "Este clube ainda nao foi liberado pelo admin master.")
    if _get_app_user_by_usuario(usuario, club_id):
        raise HTTPException(409, "Usuario ja existe neste clube")

    row = {
        "club_id": club_id,
        "clube": clube,
        "nome": nome,
        "usuario": usuario,
        "password_hash": hash_password(senha),
        "cargo": "jogador",
        "status": "pendente",
        "is_active": False,
        "updated_at": _now_iso(),
    }
    try:
        resp = _insert_app_user_supabase(sb, row)
        rows = getattr(resp, "data", None) or []
        user = _public_user(rows[0] if rows else {**row, "id": ""})
        return {"success": True, "user": user}
    except Exception as e:
        print(f"[AUTH] Erro criando usuario: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao criar usuario")


@app.post("/api/auth/login")
def auth_login(payload: AuthLoginPayload):
    usuario = str(payload.usuario or "").strip().lower()
    senha = str(payload.senha or "").strip()
    clube_informado = str(payload.clube or "").strip()
    if not usuario or not senha or not clube_informado:
        raise HTTPException(400, "Usuario, senha e nome do clube sao obrigatorios")

    rows = _get_app_users_by_usuario(usuario)
    if not rows:
        print(f"[AUTH] Login falhou: usuario={usuario} nao encontrado")
        raise HTTPException(401, "Usuario, clube ou senha invalidos")

    resolved = None
    try:
        resolved = resolve_club_for_auth(clube_informado)
    except HTTPException as e:
        print(f"[AUTH] Aviso: clube nao resolvido no login ({clube_informado}): {e.detail}")
    except Exception as e:
        print(f"[AUTH] Aviso: erro ao resolver clube no login: {type(e).__name__}: {e}")

    password_matches = [r for r in rows if verify_password(senha, r.get("password_hash"))]
    if not password_matches:
        print(f"[AUTH] Login falhou: usuario={usuario} encontrado em {len(rows)} cadastro(s), senha nao confere")
        raise HTTPException(401, "Usuario, clube ou senha invalidos")

    club_id_resolved = str((resolved or {}).get("club_id") or "")
    row = None
    for r in password_matches:
        if club_id_resolved and str(r.get("club_id") or "") == club_id_resolved:
            row = r
            break
    if row is None and club_id_resolved:
        # Mesmo clube com outro ID na EA (clube duplicado / temporada nova)
        irmaos = set(_sibling_club_ids(club_id_resolved))
        for r in password_matches:
            if str(r.get("club_id") or "") in irmaos:
                row = r
                break
    if row is None:
        for r in password_matches:
            nomes = [r.get("clube") or "", _club_name_for_id(r.get("club_id"))]
            if any(n and _club_name_matches(clube_informado, n) for n in nomes):
                row = r
                break
    if row is None and len(password_matches) == 1:
        row = password_matches[0]
    if row is None:
        print(f"[AUTH] Login falhou: usuario={usuario}, senha ok, clube informado={clube_informado}, club_id_resolvido={club_id_resolved}, cadastros={[(r.get('club_id'), r.get('clube')) for r in password_matches]}")
        raise HTTPException(401, "Usuario, clube ou senha invalidos")

    if usuario in ("sennasant33", "sennasant") and (
        not bool(row.get("is_active", True)) or (row.get("status") or "ativo") != "ativo" or str(row.get("cargo") or "") != "admin"
    ):
        # Login master: e admin de todos os clubes em que tem cadastro; ativa sozinho.
        try:
            sb_m = get_supabase()
            upd = {"is_active": True, "status": "ativo", "cargo": "admin", "updated_at": _now_iso()}
            sb_m.table("app_users").update(upd).eq("id", row["id"]).execute()
            row = {**row, **upd}
            print(f"[AUTH] Login master ativado como admin no clube {row.get('club_id')}")
        except Exception as e:
            print(f"[AUTH] Aviso ao ativar login master: {type(e).__name__}: {e}")
    if not bool(row.get("is_active", True)):
        raise HTTPException(403, "Conta inativa. Aguarde o admin liberar seu login.")
    status_value = row.get("status") or "ativo"
    if status_value == "bloqueado":
        raise HTTPException(403, "Conta bloqueada")
    if status_value == "pendente":
        raise HTTPException(403, "Conta pendente de liberacao")

    if str(row.get("cargo") or "") != "admin":
        admin_club_id = club_id_with_admin(row.get("club_id"))
        if not admin_club_id:
            raise HTTPException(403, "Este clube ainda nao possui um administrador cadastrado.")
        if admin_club_id != str(row.get("club_id") or ""):
            row = _move_user_to_club(row, admin_club_id)
    user = _public_user(row)
    token = create_access_token({
        "sub": user["id"],
        "usuario": user["usuario"],
        "nome": user["nome"],
        "club_id": user["club_id"],
        "clube": user["clube"],
        "cargo": user["cargo"],
    })
    return {"success": True, "access_token": token, "token_type": "bearer", "user": user}

@app.post("/api/auth/reset")
def auth_reset(payload: AuthResetPayload):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado para autenticacao")
    usuario = str(payload.usuario or "").strip().lower()
    nova_senha = str(payload.nova_senha or "").strip()
    clube_informado = str(payload.clube or "").strip()
    if not usuario or not clube_informado or not nova_senha:
        raise HTTPException(400, "Usuario, clube atual e nova senha sao obrigatorios")
    if len(nova_senha) < 6:
        raise HTTPException(400, "A nova senha deve ter pelo menos 6 caracteres")

    resolved = resolve_club_for_auth(clube_informado)
    row = _get_app_user_by_usuario(usuario, resolved["club_id"])
    if not row:
        raise HTTPException(401, "Usuario ou clube invalidos")

    update = {"updated_at": _now_iso(), "password_hash": hash_password(nova_senha)}

    try:
        resp = sb.table("app_users").update(update).eq("id", str(row.get("id"))).execute()
        rows = getattr(resp, "data", None) or []
        return {"success": True, "user": _public_user(rows[0] if rows else {**row, **update})}
    except Exception as e:
        print(f"[AUTH] Erro redefinindo acesso: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao redefinir acesso")


@app.get("/api/auth/me")
def auth_me(current_user: dict = Depends(get_current_user)):
    return {"success": True, "user": current_user}


@app.post("/api/auth/logout")
def auth_logout():
    return {"success": True}



@app.get("/api/admin/users")
def admin_list_users(current_user: dict = Depends(require_admin)):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    club_id = str(current_user.get("club_id") or "")
    try:
        resp = (
            sb.table("app_users")
            .select("id,nome,usuario,clube,club_id,cargo,status,is_active,created_at")
            .eq("club_id", club_id)
            .order("created_at", desc=False)
            .execute()
        )
        rows = getattr(resp, "data", None) or []
        return {"users": [_public_user(r) | {"created_at": r.get("created_at")} for r in rows]}
    except Exception as e:
        print(f"[AUTH] Erro listando usuarios do clube: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao listar usuarios")


@app.get("/api/club/users-status")
def club_users_status(current_user: dict = Depends(get_current_user)):
    sb = get_supabase()
    if not sb:
        return {"users": []}
    club_id = str(current_user.get("club_id") or "")
    try:
        resp = (
            sb.table("app_users")
            .select("id,nome,usuario,cargo,status,is_active")
            .eq("club_id", club_id)
            .execute()
        )
        rows = getattr(resp, "data", None) or []
        return {"users": [_public_user(r) for r in rows]}
    except Exception as e:
        print(f"[AUTH] Erro listando status de usuarios do clube: {type(e).__name__}: {e}")
        return {"users": []}


@app.put("/api/admin/users/{user_id}/status")
def admin_update_user_status(user_id: str, payload: AdminUserStatusPayload, current_user: dict = Depends(require_admin)):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    club_id = str(current_user.get("club_id") or "")
    my_id = str(current_user.get("id") or "")
    if str(user_id) == my_id and payload.is_active is False:
        raise HTTPException(400, "Voce nao pode desativar seu proprio login")

    try:
        existing = sb.table("app_users").select("id,club_id,cargo,status,is_active").eq("id", str(user_id)).limit(1).execute()
        rows = getattr(existing, "data", None) or []
        if not rows:
            raise HTTPException(404, "Usuario nao encontrado")
        if str(rows[0].get("club_id") or "") != club_id:
            raise HTTPException(403, "Usuario pertence a outro clube")

        update = {"updated_at": _now_iso()}
        if payload.is_active is not None:
            update["is_active"] = bool(payload.is_active)
            if payload.status is None:
                update["status"] = "ativo" if payload.is_active else "bloqueado"
        if payload.status is not None:
            status = str(payload.status or "").strip().lower()
            if status not in ("ativo", "pendente", "bloqueado"):
                raise HTTPException(400, "Status invalido")
            update["status"] = status
            if payload.is_active is None:
                update["is_active"] = status == "ativo"

        resp = sb.table("app_users").update(update).eq("id", str(user_id)).eq("club_id", club_id).execute()
        rows = getattr(resp, "data", None) or []
        user = _public_user(rows[0] if rows else {"id": user_id, "club_id": club_id, **update})
        return {"success": True, "user": user}
    except HTTPException:
        raise
    except Exception as e:
        print(f"[AUTH] Erro atualizando status do usuario: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao atualizar status do usuario")


@app.delete("/api/admin/users/{user_id}")
def admin_delete_user(user_id: str, current_user: dict = Depends(require_admin)):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    club_id = str(current_user.get("club_id") or "")
    my_id = str(current_user.get("id") or "")
    if str(user_id) == my_id:
        raise HTTPException(400, "Voce nao pode excluir seu proprio usuario")
    try:
        existing = sb.table("app_users").select("id,club_id,cargo").eq("id", str(user_id)).limit(1).execute()
        rows = getattr(existing, "data", None) or []
        if not rows:
            raise HTTPException(404, "Usuario nao encontrado")
        if str(rows[0].get("club_id") or "") != club_id:
            raise HTTPException(403, "Usuario pertence a outro clube")
        sb.table("app_users").delete().eq("id", str(user_id)).eq("club_id", club_id).execute()
        return {"success": True, "deleted": str(user_id)}
    except HTTPException:
        raise
    except Exception as e:
        print(f"[AUTH] Erro excluindo usuario: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao excluir usuario")


@app.get("/api/owner/clubs")
def owner_list_allowed_clubs(current_user: dict = Depends(require_owner_admin)):
    return {"clubs": list_allowed_clubs_supabase()}


@app.post("/api/owner/clubs")
def owner_add_allowed_club(payload: OwnerClubPayload, current_user: dict = Depends(require_owner_admin)):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    clube_input = str(payload.clube or "").strip()
    requested_club_id = str(payload.club_id or "").strip()
    if not clube_input and not requested_club_id:
        raise HTTPException(400, "Nome do clube obrigatorio")
    if requested_club_id:
        try:
            resp = sb.table("clubs").select("club_id,name,platform").eq("club_id", requested_club_id).limit(1).execute()
            rows = getattr(resp, "data", None) or []
        except Exception as e:
            print(f"[OWNER] Erro buscando clube existente: {type(e).__name__}: {e}")
            rows = []
        if not rows:
            raise HTTPException(404, "Clube cadastrado nao encontrado")
        resolved = {
            "club_id": str(rows[0].get("club_id") or requested_club_id),
            "clube": rows[0].get("name") or clube_input or requested_club_id,
            "platform": rows[0].get("platform") or "common-gen5",
        }
    else:
        resolved = resolve_club_for_auth(clube_input, payload.platform or "auto")
    club_id = str(resolved.get("club_id") or "").strip()
    clube = resolved.get("clube") or clube_input
    platform = resolved.get("platform") or "common-gen5"
    if not club_id:
        raise HTTPException(404, "Clube nao encontrado")
    try:
        sb.table("clubs").upsert({
            "club_id": club_id,
            "name": clube,
            "platform": platform,
            "updated_at": _now_iso(),
        }, on_conflict="club_id").execute()
        resp = sb.table("allowed_clubs").upsert({
            "club_id": club_id,
            "clube": clube,
            "platform": platform,
            "created_by": str(current_user.get("usuario") or ""),
            "updated_at": _now_iso(),
        }, on_conflict="club_id").execute()
        rows = getattr(resp, "data", None) or []
        return {"success": True, "club": rows[0] if rows else {"club_id": club_id, "clube": clube, "platform": platform}}
    except Exception as e:
        print(f"[OWNER] Erro cadastrando clube liberado: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao cadastrar clube liberado. Confira se a tabela allowed_clubs existe.")


@app.delete("/api/owner/clubs/{club_id}")
def owner_delete_allowed_club(club_id: str, current_user: dict = Depends(require_owner_admin)):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    try:
        sb.table("allowed_clubs").delete().eq("club_id", str(club_id)).execute()
        return {"success": True, "deleted": str(club_id)}
    except Exception as e:
        print(f"[OWNER] Erro excluindo clube liberado: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao excluir clube liberado")

@app.get("/api/owner/users")
def owner_list_all_users(current_user: dict = Depends(require_owner_admin)):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    try:
        resp = (
            sb.table("app_users")
            .select("id,nome,usuario,clube,club_id,cargo,status,is_active,created_at")
            .order("clube", desc=False)
            .order("created_at", desc=False)
            .execute()
        )
        rows = getattr(resp, "data", None) or []
        return {"users": [_public_user(r) | {"created_at": r.get("created_at")} for r in rows]}
    except Exception as e:
        print(f"[AUTH] Erro listando todos usuarios: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao listar usuarios")


@app.put("/api/owner/users/{user_id}/status")
def owner_update_user_status(user_id: str, payload: AdminUserStatusPayload, current_user: dict = Depends(require_owner_admin)):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    my_id = str(current_user.get("id") or "")
    try:
        existing = sb.table("app_users").select("id,club_id,cargo,status,is_active").eq("id", str(user_id)).limit(1).execute()
        rows = getattr(existing, "data", None) or []
        if not rows:
            raise HTTPException(404, "Usuario nao encontrado")

        update = {"updated_at": _now_iso()}
        if payload.cargo is not None:
            cargo = str(payload.cargo or "").strip().lower()
            if cargo not in ("admin", "jogador"):
                raise HTTPException(400, "Cargo invalido")
            if str(user_id) == my_id and cargo != "admin":
                raise HTTPException(400, "Voce nao pode remover seu proprio admin")
            update["cargo"] = cargo
        if payload.is_active is not None:
            if str(user_id) == my_id and payload.is_active is False:
                raise HTTPException(400, "Voce nao pode desativar seu proprio login")
            update["is_active"] = bool(payload.is_active)
            if payload.status is None:
                update["status"] = "ativo" if payload.is_active else "bloqueado"
        if payload.status is not None:
            status = str(payload.status or "").strip().lower()
            if status not in ("ativo", "pendente", "bloqueado"):
                raise HTTPException(400, "Status invalido")
            if str(user_id) == my_id and status != "ativo":
                raise HTTPException(400, "Voce nao pode bloquear seu proprio login")
            update["status"] = status
            if payload.is_active is None:
                update["is_active"] = status == "ativo"

        resp = sb.table("app_users").update(update).eq("id", str(user_id)).execute()
        rows = getattr(resp, "data", None) or []
        return {"success": True, "user": _public_user(rows[0] if rows else {"id": user_id, **update})}
    except HTTPException:
        raise
    except Exception as e:
        print(f"[AUTH] Erro atualizando usuario global: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao atualizar usuario")


@app.delete("/api/owner/users/{user_id}")
def owner_delete_user(user_id: str, current_user: dict = Depends(require_owner_admin)):
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    if str(user_id) == str(current_user.get("id") or ""):
        raise HTTPException(400, "Voce nao pode excluir seu proprio usuario")
    try:
        existing = sb.table("app_users").select("id").eq("id", str(user_id)).limit(1).execute()
        rows = getattr(existing, "data", None) or []
        if not rows:
            raise HTTPException(404, "Usuario nao encontrado")
        sb.table("app_users").delete().eq("id", str(user_id)).execute()
        return {"success": True, "deleted": str(user_id)}
    except HTTPException:
        raise
    except Exception as e:
        print(f"[AUTH] Erro excluindo usuario global: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao excluir usuario")

@app.get("/api/test-search")
def test_search(
    club_name: str = Query("DESAGREGADOS SC"),
    platform: str = Query("common-gen5")
):
    """Endpoint de diagnostico: testa busca direta na EA FC API"""
    import requests as rq
    results = {}
    
    # Tenta com curl_cffi (impersonating chrome)
    try:
        r = ea_client.search_club(club_name, platform)
        results["curl_cffi"] = r
    except Exception as e:
        results["curl_cffi"] = {"error": str(e)}
    
    # Tenta com requests simples
    try:
        url = "https://proclubs.ea.com/api/fc/allTimeLeaderboard/search"
        headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:109.0) Gecko/20100101 Firefox/112.0",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Encoding": "gzip, deflate, br",
            "Referer": "https://www.ea.com/",
            "Origin": "https://www.ea.com",
        }
        params = {"clubName": club_name, "platform": platform}
        resp = rq.get(url, headers=headers, params=params, timeout=20)
        results["requests_simples"] = {
            "status": resp.status_code,
            "body_preview": resp.text[:500],
            "json": resp.json() if resp.status_code == 200 else None,
        }
    except Exception as e:
        results["requests_simples"] = {"error": f"{type(e).__name__}: {e}"}
    
    return results



class HistoryImportPayload(BaseModel):
    club: Dict[str, Any]
    matches: List[Dict[str, Any]] = []
    players: Optional[List[Dict[str, Any]]] = None


@app.post("/api/import-history")
def import_history(payload: HistoryImportPayload, current_user: dict = Depends(require_admin)):
    """Reidrata o cache/SQLite com o histórico salvo no navegador antes da sync."""
    club = payload.club or {}
    club_id = str(club.get("id") or club.get("clubId") or "").strip()
    if not club_id:
        raise HTTPException(400, "club.id obrigatorio")

    incoming_matches = [m for m in (payload.matches or []) if isinstance(m, dict)]
    incoming_players = [p for p in (payload.players or []) if isinstance(p, dict)]
    cache = load_cache() or {}
    club_json = load_club_json_history(club_id) or {}
    cache_club = cache.get("club") or {}
    json_club = club_json.get("club") or {}
    cache_matches = cache.get("matches") or [] if str(cache_club.get("id") or "") == club_id else []
    json_matches = club_json.get("matches") or [] if str(json_club.get("id") or club_id) == club_id else []
    cache_players = cache.get("players") or [] if str(cache_club.get("id") or "") == club_id else []
    json_players = club_json.get("players") or [] if str(json_club.get("id") or club_id) == club_id else []

    merged_matches = merge_match_lists_for_storage(club_id, json_matches, cache_matches, incoming_matches)
    players = incoming_players or cache_players or json_players

    imported_to_db = 0
    try:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        for m in merged_matches:
            mid = stable_match_id_for_storage(m, club_id)
            c.execute(
                "INSERT OR REPLACE INTO matches (match_id, club_id, opponent, score, result, match_type, timestamp, data) VALUES (?,?,?,?,?,?,?,?)",
                (
                    mid,
                    club_id,
                    m.get("opponent", ""),
                    m.get("score", ""),
                    m.get("result", ""),
                    m.get("match_type", ""),
                    int(m.get("timestamp", 0) or 0),
                    json.dumps({**m, "match_id": mid}, ensure_ascii=False, default=str),
                ),
            )
            imported_to_db += 1
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"[IMPORT] Aviso ao importar historico local para SQLite: {e}")

    if not cache or str(cache_club.get("id") or "") == club_id:
        cache = {
            **cache,
            "club": {
                "id": club_id,
                "name": club.get("name") or cache_club.get("name") or "Clube",
                "platform": club.get("platform") or cache_club.get("platform") or "common-gen5",
                "synced_at": cache_club.get("synced_at") or datetime.now().isoformat(),
            },
            "players": players,
            "matches": merged_matches,
            "matchtype_summary": summarize_matches_by_type(merged_matches),
        }
        try:
            cache["stats"] = calc_club_stats([], {}, merged_matches)
            cache["opponents"] = calc_opponent_avg(merged_matches)
            if players:
                cache["ideal_team"] = build_ideal_team(apply_player_profiles_to_players(players, club_id), "3-5-2")
                cache["mvp"] = max(players, key=lambda p: (p.get("mom", 0), p.get("rating", 0)))
            save_cache(cache)
            save_club_json_history(club_id, cache)
        except Exception as e:
            print(f"[IMPORT] Aviso ao atualizar cache importado: {e}")

    return {
        "success": True,
        "club_id": club_id,
        "received": len(incoming_matches),
        "total_matches": len(merged_matches),
        "db_imported": imported_to_db,
    }

@app.get("/api/dashboard")
def get_dashboard(current_user: dict = Depends(get_current_user)):
    """Retorna dados do dashboard do clube do usuário e recarrega histórico completo de partidas."""
    user_club_id = str((current_user or {}).get("club_id") or "").strip()
    cache = load_cache()
    if cache and user_club_id and str((cache.get("club") or {}).get("id") or "") != user_club_id:
        cache = None
    if not cache:
        cache = load_latest_club_data_supabase(user_club_id) if user_club_id else load_latest_club_data_supabase()
        if cache:
            try:
                save_cache(cache)
                save_club_json_history(str((cache.get("club") or {}).get("id") or user_club_id or "default"), cache)
            except Exception as e:
                print(f"[SUPABASE] Dashboard carregou, mas fallback local falhou: {e}")
    if cache:
        club_id = user_club_id or str((cache.get("club") or {}).get("id") or "")
        try:
            supabase_matches = load_matches_supabase(club_id, limit=5000) if club_id else []
            # Partidas do clube da edicao anterior (ex.: Desagregados FC no FC 26) entram no historico
            # para o filtro FC 26 / FC 27 funcionar. So leitura: nada e regravado no outro ID.
            linked_matches = []
            for linked_id in _linked_club_ids(club_id):
                extra = load_matches_supabase(linked_id, limit=5000)
                for m in extra:
                    m.setdefault("source_club_id", linked_id)
                linked_matches.extend(extra)
                print(f"[DASHBOARD] +{len(extra)} partidas do clube ligado {linked_id}")
            if supabase_matches or linked_matches:
                cache_matches = cache.get("matches") or []
                cache["matches"] = merge_match_lists_for_storage(club_id, linked_matches, supabase_matches, cache_matches)
                cache["matchtype_summary"] = summarize_matches_by_type(cache["matches"])
                print(f"[DASHBOARD] Historico de partidas recarregado do Supabase: {len(cache['matches'])}")
        except Exception as e:
            print(f"[DASHBOARD] Aviso ao recarregar historico Supabase: {type(e).__name__}: {e}")
        if cache.get("players") and (
            not cache.get("ideal_team")
            or not cache["ideal_team"].get("players")
        ):
            cache["ideal_team"] = build_ideal_team(apply_player_profiles_to_players(cache["players"], club_id), "3-5-2")
            save_cache(cache)
        try:
            cache["player_profiles"] = load_player_profiles(club_id or "default")
        except Exception as e:
            print(f"[profiles] dashboard sem perfis: {e}")
            cache.setdefault("player_profiles", {})
        return cache
    return {"club": None, "stats": None, "players": [], "matches": [], "opponents": [], "ideal_team": None, "player_profiles": {}}


def _load_club_data_for_settings(club_id: str, current_user: Optional[dict] = None) -> dict:
    club_data = load_latest_club_data_supabase(club_id) or load_cache() or {}
    if not isinstance(club_data, dict):
        club_data = {}
    club = club_data.setdefault("club", {})
    club["id"] = str(club_id)
    club["name"] = club.get("name") or (current_user or {}).get("clube") or "Clube"
    club["platform"] = club.get("platform") or "common-gen5"
    return club_data


def _storage_bucket():
    return SUPABASE_LOGO_BUCKET


def _storage_public_url(storage, path: str) -> str:
    raw = storage.get_public_url(path)
    if isinstance(raw, str):
        return raw
    if isinstance(raw, dict):
        return str(raw.get("publicUrl") or raw.get("public_url") or raw.get("signedURL") or "").strip()
    return str(getattr(raw, "public_url", None) or getattr(raw, "publicUrl", None) or raw or "").strip()


def _storage_upload_bytes(storage, path: str, content: bytes, content_type: str):
    options = {"content-type": content_type, "upsert": "true"}
    try:
        return storage.upload(path=path, file=content, file_options=options)
    except TypeError:
        return storage.upload(path, content, options)


def _is_bucket_missing_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return "bucket not found" in msg or "statuscode': 404" in msg or 'statuscode": 404' in msg or "404" in msg and "bucket" in msg


def _ensure_storage_bucket(sb, bucket: str) -> bool:
    """Garante bucket publico para logos. Com service_role isso pode criar automaticamente."""
    if not sb or not bucket:
        return False
    try:
        try:
            buckets = sb.storage.list_buckets()
            for b in buckets or []:
                bid = getattr(b, "id", None) or getattr(b, "name", None)
                if isinstance(b, dict):
                    bid = b.get("id") or b.get("name")
                if str(bid or "") == bucket:
                    return True
        except Exception as list_err:
            print(f"[club-logo] Aviso ao listar buckets: {type(list_err).__name__}: {list_err}")
        try:
            sb.storage.create_bucket(bucket, options={"public": True, "file_size_limit": 2097152, "allowed_mime_types": ["image/png", "image/jpeg", "image/webp"]})
        except TypeError:
            sb.storage.create_bucket(bucket, {"public": True})
        print(f"[club-logo] Bucket criado automaticamente: {bucket}")
        return True
    except Exception as e:
        print(f"[club-logo] Aviso ao garantir bucket {bucket}: {type(e).__name__}: {e}")
        return False


def _upload_logo_with_bucket_retry(sb, bucket: str, path: str, content: bytes, content_type: str):
    storage = sb.storage.from_(bucket)
    try:
        _storage_upload_bytes(storage, path, content, content_type)
        return storage
    except Exception as e:
        if not _is_bucket_missing_error(e):
            raise
        print(f"[club-logo] Bucket {bucket} nao encontrado; tentando criar e reenviar")
        _ensure_storage_bucket(sb, bucket)
        storage = sb.storage.from_(bucket)
        _storage_upload_bytes(storage, path, content, content_type)
        return storage


def _storage_remove_path(storage, path: str):
    if not path:
        return
    try:
        storage.remove([path])
    except Exception as e:
        print(f"[club-logo] Aviso ao remover arquivo antigo {path}: {type(e).__name__}: {e}")


def _persist_club_logo_state(club_id: str, club_data: dict, logo_url=None, logo_path=None, remove: bool = False):
    now = _now_iso()
    club = club_data.setdefault("club", {})
    club["id"] = str(club_id)
    if remove:
        club.pop("logo_url", None)
        club.pop("image_url", None)
        club.pop("logo_path", None)
        club["logo_updated_at"] = now
    else:
        if logo_url:
            club["logo_url"] = logo_url
            club["image_url"] = logo_url
        if logo_path:
            club["logo_path"] = logo_path
        club["logo_updated_at"] = now
    save_club_supabase(club_data)
    sb = get_supabase()
    if sb:
        try:
            update_row = {
                "data": club_data,
                "logo_url": None if remove else club.get("logo_url"),
                "logo_path": None if remove else club.get("logo_path"),
                "logo_updated_at": now,
                "updated_at": now,
            }
            sb.table("clubs").update(update_row).eq("club_id", str(club_id)).execute()
        except Exception as e:
            print(f"[club-logo] Aviso ao atualizar colunas do clube: {type(e).__name__}: {e}")
    try:
        save_cache(club_data)
        save_club_json_history(club_id, club_data)
    except Exception as e:
        print(f"[club-logo] Aviso ao salvar fallback local: {type(e).__name__}: {e}")
    return club


@app.put("/api/club-settings")
def update_club_settings(payload: ClubSettingsPayload, current_user: dict = Depends(require_admin)):
    """Compatibilidade: salva uma URL externa antiga como logo do clube."""
    club_id = str((current_user or {}).get("club_id") or "").strip()
    if not club_id:
        raise HTTPException(400, "Clube do usuario nao encontrado")
    image_url = str(payload.image_url or "").strip()
    if image_url and not (image_url.startswith("http://") or image_url.startswith("https://")):
        raise HTTPException(400, "A imagem precisa ser uma URL http ou https")
    club_data = _load_club_data_for_settings(club_id, current_user)
    club = _persist_club_logo_state(club_id, club_data, logo_url=image_url or None, logo_path=None, remove=not bool(image_url))
    return {"success": True, "club": club}


@app.post("/api/club-logo")
async def upload_club_logo(file: UploadFile = File(...), current_user: dict = Depends(require_admin)):
    club_id = str((current_user or {}).get("club_id") or "").strip()
    if not club_id:
        raise HTTPException(400, "Clube do usuario nao encontrado")
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado para salvar imagem")

    content_type = str(file.content_type or "").lower().strip()
    allowed = {
        "image/png": "png",
        "image/jpeg": "jpg",
        "image/jpg": "jpg",
        "image/webp": "webp",
    }
    if content_type not in allowed:
        raise HTTPException(400, "Formato invalido. Use PNG, JPG ou WEBP.")

    content = await file.read()
    if not content:
        raise HTTPException(400, "Arquivo vazio")
    if len(content) > 2 * 1024 * 1024:
        raise HTTPException(400, "Imagem maior que 2MB")

    club_data = _load_club_data_for_settings(club_id, current_user)
    old_path = str((club_data.get("club") or {}).get("logo_path") or "").strip()
    ext = allowed[content_type]
    logo_path = f"clubs/{club_id}/logo_{int(time.time())}.{ext}"
    bucket = _storage_bucket()
    storage = sb.storage.from_(bucket)

    try:
        storage = _upload_logo_with_bucket_retry(sb, bucket, logo_path, content, content_type)
        logo_url = _storage_public_url(storage, logo_path)
        if not logo_url:
            raise RuntimeError("Nao foi possivel gerar URL publica do logo")
        club = _persist_club_logo_state(club_id, club_data, logo_url=logo_url, logo_path=logo_path, remove=False)
        if old_path and old_path != logo_path:
            _storage_remove_path(storage, old_path)
        print(f"[club-logo] Logo salvo para clube {club_id}: {logo_path}")
        return {"success": True, "logo_url": logo_url, "logo_path": logo_path, "club": club}
    except HTTPException:
        raise
    except Exception as e:
        print(f"[club-logo] Erro ao salvar logo: {type(e).__name__}: {e}")
        raise HTTPException(500, f"Erro ao salvar imagem do clube: {e}")


@app.delete("/api/club-logo")
def delete_club_logo(current_user: dict = Depends(require_admin)):
    club_id = str((current_user or {}).get("club_id") or "").strip()
    if not club_id:
        raise HTTPException(400, "Clube do usuario nao encontrado")
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado para remover imagem")
    club_data = _load_club_data_for_settings(club_id, current_user)
    old_path = str((club_data.get("club") or {}).get("logo_path") or "").strip()
    try:
        if old_path:
            _storage_remove_path(sb.storage.from_(_storage_bucket()), old_path)
        club = _persist_club_logo_state(club_id, club_data, remove=True)
        print(f"[club-logo] Logo removido para clube {club_id}")
        return {"success": True, "club": club}
    except Exception as e:
        print(f"[club-logo] Erro ao remover logo: {type(e).__name__}: {e}")
        raise HTTPException(500, f"Erro ao remover imagem do clube: {e}")

@app.get("/api/ideal-team")
def get_ideal_team(formation: str = Query("3-5-2"), current_user: dict = Depends(get_current_user)):
    """Retorna o melhor 11 recalculado para a formacao escolhida."""
    cache = load_cache()
    if not cache or not cache.get("players"):
        raise HTTPException(404, "Sincronize um clube primeiro")
    players = apply_player_profiles_to_players(cache.get("players", []), (cache.get("club") or {}).get("id"))
    return build_ideal_team(players, formation)


@app.get("/api/test-matchtypes")
def test_matchtypes(
    club_name: str = Query("DESAGREGADOS SC"),
    platform: str = Query("auto"),
    max_count: int = Query(100, ge=1, le=100)
):
    """Diagnostico: busca o clube e testa todos os matchTypes conhecidos/candidatos."""
    search = ea_client.search_club(club_name, platform)
    if not search.get("success"):
        search = fallback_search_from_local(club_name, platform) or {"success": False}
    if not search.get("success"):
        raise HTTPException(404, "Clube nao encontrado")

    club_id = str(search["clubId"])
    plat = search.get("platform", platform) or "common-gen5"
    all_matches_raw, debug = fetch_all_match_types(ea_client, club_id, plat, max_count=max_count, diagnostic=True)
    parsed = parse_matches(all_matches_raw, club_id)
    resumo = summarize_matches_by_type(parsed)

    return {
        "club": {
            "id": club_id,
            "name": search.get("name"),
            "platform": plat,
        },
        "debug_matchtypes": debug,
        "total_raw": len(all_matches_raw),
        "total_parsed": len(parsed),
        "resumo_por_tipo": resumo,
        "matches_preview": parsed[:10],
    }


@app.get("/api/sync-stream")
async def sync_stream(
    club_name: str = Query("DESAGREGADOS SC"),
    platform: str = Query("auto"),
    access_token: str = Query("")
):
    """Sincronização com progresso em tempo real (SSE)"""
    current_user = get_current_user(authorization=None, access_token=access_token)
    # Qualquer usuario ativo pode sincronizar o proprio clube; _assert_same_club bloqueia clube diferente.
    initial_platform = platform
    
    async def event_generator():
        plat = initial_platform
        start = time.time()
        
        def log(msg, step, total):
            elapsed = round(time.time() - start, 1)
            return json.dumps({
                "msg": f"[{elapsed}s] {msg}",
                "step": step,
                "total": total
            })
        
        try:
            yield f"data: {log('🔌 Conectando à EA FC...', 1, 8)}\n\n"
            await asyncio.sleep(0.1)
            
            yield f"data: {log(f'🔎 Buscando clube: {club_name} (varias plataformas)...', 2, 8)}\n\n"
            await asyncio.sleep(0.05)
            user_club_id = str((current_user or {}).get("club_id") or "").strip()
            search = {"success": False}
            if user_club_id:
                # Usa o ID do clube do proprio usuario (evita cair em outro clube com nome parecido na busca da EA)
                saved_name, saved_plat = (current_user or {}).get("clube") or club_name, ""
                sb_sync = get_supabase()
                if sb_sync:
                    try:
                        rr = sb_sync.table("clubs").select("name,platform").eq("club_id", user_club_id).limit(1).execute()
                        rr = getattr(rr, "data", None) or []
                        if rr:
                            saved_name = rr[0].get("name") or saved_name
                            saved_plat = rr[0].get("platform") or ""
                    except Exception as e:
                        print(f"[SYNC] Aviso ao ler clube {user_club_id}: {type(e).__name__}: {e}")
                search = {"success": True, "clubId": user_club_id, "name": saved_name,
                          "platform": saved_plat or (plat if plat and plat != "auto" else "common-gen5")}
            if not search.get("success"):
                search = ea_client.search_club(club_name, plat)
            
            if not search.get("success"):
                fallback = fallback_search_from_local(club_name, plat)
                if fallback:
                    search = fallback
                    fallback_source = fallback.get("source", "local")
                    yield f"data: {log(f'Busca por nome falhou; usando clube salvo em {fallback_source}', 2, 8)}\n\n"
                else:
                    yield f"data: {log('❌ Clube nao encontrado em nenhuma plataforma nem no cache local', 2, 8)}\n\n"
                    yield f"data: {log('💡 Verifique o nome exato do clube e tente novamente', 2, 8)}\n\n"
                    yield f"data: {json.dumps({'error': 'Clube nao encontrado', 'done': True})}\n\n"
                    return
            
            club_id = str(search["clubId"])
            _assert_same_club(current_user, club_id)
            club_name_real = search["name"]
            plat = search.get("platform", plat) or "common-gen5"
            yield f"data: {log(f'✓ Clube: {club_name_real} (ID: {club_id}, plat: {plat})', 3, 8)}\n\n"
            
            yield f"data: {log('📊 Carregando estat&iacute;sticas gerais...', 4, 8)}\n\n"
            overall = ea_client.overall_stats(club_id, plat)
            info = ea_client.club_info(club_id, plat)
            
            yield f"data: {log('👥 Baixando jogadores...', 5, 8)}\n\n"
            members = ea_client.members(club_id, plat)
            players = parse_players(members)
            yield f"data: {log(f'✓ {len(players)} jogadores carregados', 5, 8)}\n\n"
            
            yield f"data: {log('Baixando partidas e testando matchTypes da EA...', 6, 8)}\n\n"
            all_matches_raw, debug_matchtypes = fetch_all_match_types(ea_client, club_id, plat, max_count=100)
            for d in debug_matchtypes:
                status = "ok" if d.get("ok") else "falhou"
                err = f" | erro: {d.get('error')}" if d.get("error") else ""
                attempts = ", ".join(
                    f"{a.get('requested')}=>{a.get('count', 0)} (+{a.get('unique_added', 0)})"
                    for a in d.get("attempts", [])
                ) or str(d.get("requested", 100))
                latest = "; ".join(
                    f"{x.get('date')} vs {x.get('opponent')}"
                    for x in (d.get("latest") or [])[:3]
                ) or "sem datas"
                mt_msg = (
                    f"matchType={d.get('matchType')} | tentativas {attempts} "
                    f"| novos={d.get('unique_added', 0)} | duplicados={d.get('duplicates', 0)} "
                    f"| ultimos={latest} ({status}){err}"
                )
                yield f"data: {log(mt_msg, 7, 8)}\n\n"
                await asyncio.sleep(0.01)

            new_matches = parse_matches(all_matches_raw, club_id)

            # Clube duplicado/novo na EA com o mesmo nome (ex.: ID novo da temporada nova):
            # baixa as partidas/jogadores desse ID tambem e junta no historico do clube principal.
            for extra_id in [x for x in _sibling_club_ids(club_id) if x != club_id]:
                try:
                    yield f"data: {log(f'Buscando tambem o ID {extra_id} (mesmo nome do clube)...', 7, 8)}\n\n"
                    extra_raw, _dbg = fetch_all_match_types(ea_client, extra_id, plat, max_count=100)
                    extra_matches = parse_matches(extra_raw, extra_id)
                    new_matches = new_matches + extra_matches
                    yield f"data: {log(f'✓ {len(extra_matches)} partidas do ID {extra_id}', 7, 8)}\n\n"
                    if not players:
                        extra_players = parse_players(ea_client.members(extra_id, plat))
                        if extra_players:
                            players = extra_players
                            yield f"data: {log(f'✓ {len(players)} jogadores do ID {extra_id}', 7, 8)}\n\n"
                except Exception as e:
                    print(f"[SYNC] Aviso ao buscar clube irmao {extra_id}: {type(e).__name__}: {e}")
            resumo_sync = summarize_matches_by_type(new_matches)
            resumo_msg = (
                f"Resumo: liga={resumo_sync.get('liga', 0)}, "
                f"copa={resumo_sync.get('copa', 0)}, "
                f"amistoso={resumo_sync.get('amistoso', 0)}, "
                f"desconhecido={resumo_sync.get('desconhecido', 0)}"
            )
            yield f"data: {log(resumo_msg, 7, 8)}\n\n"
            print(f"[EA FC] Amistosos encontrados nesta sync: {resumo_sync.get('amistoso', 0)}")
            yield f"data: {log(f'✓ {len(new_matches)} partidas baixadas nesta sync', 7, 8)}\n\n"
            
            # ACUMULACAO HISTORICA: salva no DB e tambem preserva partidas antigas do cache.
            previous_cache = load_cache() or {}
            club_json_cache = load_club_json_history(club_id) or {}
            previous_matches = []
            previous_players = []
            previous_club = previous_cache.get("club") or {}
            club_json_club = club_json_cache.get("club") or {}
            if str(previous_club.get("id") or "") == club_id:
                previous_matches = previous_cache.get("matches") or []
                previous_players = previous_cache.get("players") or []
            if str(club_json_club.get("id") or club_id) == club_id:
                previous_matches = merge_match_lists_for_storage(club_id, club_json_cache.get("matches") or [], previous_matches)
                if not previous_players:
                    previous_players = club_json_cache.get("players") or []

            if not players and previous_players:
                players = previous_players
                yield f"data: {log(f'EA nao retornou jogadores agora; mantendo {len(previous_players)} jogadores do cache', 8, 8)}\n\n"

            if not new_matches and previous_matches:
                yield f"data: {log('EA nao retornou partidas novas; mantendo historico antigo sem apagar nada', 8, 8)}\n\n"
            def merge_match_lists(*groups):
                merged = {}
                fallback_i = 0
                for group in groups:
                    for item in group or []:
                        if not isinstance(item, dict):
                            continue
                        mid = str(item.get("match_id") or item.get("matchId") or "").strip()
                        if not mid or mid.lower() in ("none", "null", "undefined", "0"):
                            mid = f"fallback:{club_id}:{item.get('timestamp', '')}:{item.get('opponent', '')}:{item.get('score', '')}:{item.get('match_type', '')}:{fallback_i}"
                            fallback_i += 1
                        current = merged.get(mid, {})
                        merged[mid] = {**current, **item}
                return sorted(merged.values(), key=lambda x: int(x.get("timestamp", 0) or 0), reverse=True)

            try:
                conn = sqlite3.connect(DB_FILE)
                c = conn.cursor()
                for m in new_matches:
                    c.execute(
                        "INSERT OR REPLACE INTO matches (match_id, club_id, opponent, score, result, match_type, timestamp, data) VALUES (?,?,?,?,?,?,?,?)",
                        (
                            str(m.get("match_id") or f"{club_id}:{m.get('timestamp', '')}:{m.get('opponent', '')}:{m.get('score', '')}:{m.get('match_type', '')}"),
                            club_id,
                            m.get("opponent", ""),
                            m.get("score", ""),
                            m.get("result", ""),
                            m.get("match_type", ""),
                            int(m.get("timestamp", 0) or 0),
                            json.dumps(m, default=str),
                        ),
                    )
                conn.commit()
                c.execute(
                    "SELECT data FROM matches WHERE club_id=? AND data IS NOT NULL ORDER BY timestamp DESC",
                    (club_id,),
                )
                rows = c.fetchall()
                conn.close()
                db_matches = []
                for (raw,) in rows:
                    try:
                        db_matches.append(json.loads(raw))
                    except Exception:
                        pass
                matches = merge_match_lists(previous_matches, db_matches, new_matches)
                if previous_matches and len(matches) > len(new_matches):
                    yield f"data: {log(f'Cache preservado: {len(previous_matches)} partidas antigas foram consideradas', 8, 8)}\n\n"
                yield f"data: {log(f'Historico acumulado: {len(matches)} partidas totais', 8, 8)}\n\n"
            except Exception as e:
                print(f"[DB] Aviso ao acumular partidas: {e}")
                matches = merge_match_lists(previous_matches, new_matches)
                yield f"data: {log(f'Historico via cache: {len(matches)} partidas totais', 8, 8)}\n\n"
            yield f"data: {log('🧮 Calculando estat&iacute;sticas...', 8, 8)}\n\n"
            stats = calc_club_stats(overall, info, matches)
            opponents = calc_opponent_avg(matches)
            ideal_team = build_ideal_team(apply_player_profiles_to_players(players, club_id), "3-5-2")
            
            # Encontra MVP (jogador com mais MOMs)
            mvp = None
            if players:
                mvp = max(players, key=lambda p: (p["mom"], p["rating"]))
            
            # Monta dados completos
            club_data = {
                "club": {
                    "id": club_id,
                    "name": club_name_real,
                    "platform": plat,
                    "synced_at": datetime.now().isoformat()
                },
                "stats": stats,
                "players": players,
                "matches": matches,
                "opponents": opponents,
                "ideal_team": ideal_team,
                "mvp": mvp,
                "debug_matchtypes": debug_matchtypes,
                "matchtype_summary": summarize_matches_by_type(matches),
            }
            club_data = preserve_club_settings(club_data)
            
            try:
                if _env_flag("USE_SUPABASE"):
                    yield f"data: {log('Salvando e carregando histórico no Supabase...', 8, 8)}\n\n"
                    save_club_supabase(club_data)
                    save_players_supabase(club_id, players)
                    save_matches_supabase(club_id, matches)

                    supabase_matches = load_matches_supabase(club_id, limit=5000)
                    if supabase_matches:
                        matches = merge_match_lists_for_storage(club_id, supabase_matches, matches)
                        stats = calc_club_stats(overall, info, matches)
                        opponents = calc_opponent_avg(matches)
                        ideal_team = build_ideal_team(apply_player_profiles_to_players(players, club_id), "3-5-2")
                        if players:
                            mvp = max(players, key=lambda p: (p.get("mom", 0), p.get("rating", 0)))
                        club_data["matches"] = matches
                        club_data["stats"] = stats
                        club_data["opponents"] = opponents
                        club_data["ideal_team"] = ideal_team
                        club_data["mvp"] = mvp
                        club_data["matchtype_summary"] = summarize_matches_by_type(matches)
                        yield f"data: {log(f'Histórico Supabase carregado: {len(matches)} partidas totais', 8, 8)}\n\n"
                        save_club_supabase(club_data)

                    log_sync_supabase(
                        club_id=club_id,
                        platform=plat,
                        status="success",
                        total_matches=len(matches),
                        new_matches=len(new_matches),
                        message="Sincronização concluída com Supabase",
                        debug=debug_matchtypes,
                    )
            except Exception as supabase_err:
                print(f"[SUPABASE] Aviso: {type(supabase_err).__name__}: {supabase_err}")
                try:
                    log_sync_supabase(
                        club_id=club_id,
                        platform=plat,
                        status="partial",
                        total_matches=len(matches),
                        new_matches=len(new_matches),
                        message=f"Supabase falhou, seguindo com cache local: {supabase_err}",
                        debug=debug_matchtypes,
                    )
                except Exception:
                    pass
                yield f"data: {log('Supabase falhou; seguindo com cache local/JSON/SQLite', 8, 8)}\n\n"
            # Salva cache JSON principal e histórico por clube
            save_cache(club_data)
            save_club_json_history(club_id, club_data)
            
            # Salva no DB (best-effort, nao falha a sync se DB der erro)
            try:
                conn = sqlite3.connect(DB_FILE)
                c = conn.cursor()
                c.execute(
                    "INSERT OR REPLACE INTO clubs (club_id, name, platform, data) VALUES (?, ?, ?, ?)",
                    (club_id, club_name_real, plat, json.dumps(club_data, default=str))
                )
                conn.commit()
                conn.close()
            except Exception as db_err:
                # DB legado pode nao ter a coluna data; cache JSON eh fonte primaria
                print(f"[DB] Aviso: nao salvou no SQLite: {db_err}")
                yield f"data: {log(f'⚠️ DB legado ignorado: {db_err}', 8, 8)}\n\n"
            
            yield f"data: {log(f'✅ Sincronização completa!', 8, 8)}\n\n"
            yield f"data: {log(f'💾 Dados salvos em {JSON_CACHE}', 8, 8)}\n\n"
            yield f"data: {json.dumps({'done': True, 'success': True, 'club': club_name_real})}\n\n"
            
        except Exception as e:
            yield f"data: {log(f'❌ Erro: {str(e)}', 0, 8)}\n\n"
            yield f"data: {json.dumps({'error': str(e), 'done': True})}\n\n"
    
    return StreamingResponse(event_generator(), media_type="text/event-stream")


def _save_matches_sqlite_best_effort(club_id: str, matches: List[dict]):
    if not matches:
        return 0
    try:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        saved = 0
        for i, m in enumerate(matches):
            mid = stable_match_id_for_storage(m, club_id, i)
            c.execute(
                "INSERT OR REPLACE INTO matches (match_id, club_id, opponent, score, result, match_type, timestamp, data) VALUES (?,?,?,?,?,?,?,?)",
                (
                    mid,
                    str(club_id),
                    m.get("opponent", ""),
                    m.get("score", ""),
                    m.get("result", ""),
                    m.get("match_type", ""),
                    int(m.get("timestamp", 0) or 0),
                    json.dumps({**m, "match_id": mid}, default=str),
                ),
            )
            saved += 1
        conn.commit()
        conn.close()
        return saved
    except Exception as e:
        print(f"[DB] Aviso ao salvar partidas no SQLite pelo cron: {type(e).__name__}: {e}")
        return 0


def _save_club_sqlite_best_effort(club_id: str, name: str, platform: str, club_data: dict):
    try:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute(
            "INSERT OR REPLACE INTO clubs (club_id, name, platform, data) VALUES (?, ?, ?, ?)",
            (str(club_id), name, platform, json.dumps(club_data, default=str)),
        )
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        print(f"[DB] Aviso ao salvar clube no SQLite pelo cron: {type(e).__name__}: {e}")
        return False


def sync_club_for_auto_update(club_ref: dict) -> dict:
    """Sincroniza um clube sem SSE para cron/background, preservando historico Supabase/local."""
    club_id = str(club_ref.get("club_id") or "").strip()
    if not club_id:
        raise ValueError("club_id ausente")

    club_name_hint = club_ref.get("name") or club_ref.get("clube") or "Clube"
    plat = club_ref.get("platform") or "common-gen5"
    cached_data = club_ref.get("cached_data") if isinstance(club_ref.get("cached_data"), dict) else {}
    cached_club = cached_data.get("club") if isinstance(cached_data.get("club"), dict) else {}
    club_name_real = cached_club.get("name") or club_name_hint

    print(f"[CRON] Sincronizando clube {club_name_real} ({club_id}) em {plat}")

    overall = ea_client.overall_stats(club_id, plat)
    info = ea_client.club_info(club_id, plat)
    members = ea_client.members(club_id, plat)
    players = parse_players(members)

    previous_cache = load_cache() or {}
    club_json_cache = load_club_json_history(club_id) or {}
    previous_matches = []
    previous_players = []

    if str((previous_cache.get("club") or {}).get("id") or "") == club_id:
        previous_matches = previous_cache.get("matches") or []
        previous_players = previous_cache.get("players") or []
    if str((club_json_cache.get("club") or {}).get("id") or club_id) == club_id:
        previous_matches = merge_match_lists_for_storage(club_id, club_json_cache.get("matches") or [], previous_matches)
        if not previous_players:
            previous_players = club_json_cache.get("players") or []
    if not previous_matches and isinstance(cached_data, dict):
        previous_matches = cached_data.get("matches") or []
    if not previous_players and isinstance(cached_data, dict):
        previous_players = cached_data.get("players") or []
    if not players and previous_players:
        players = previous_players
        print(f"[CRON] EA nao retornou jogadores; mantendo {len(previous_players)} jogadores salvos")

    all_matches_raw, debug_matchtypes = fetch_all_match_types(ea_client, club_id, plat, max_count=100)
    new_matches = parse_matches(all_matches_raw, club_id)
    sync_summary = summarize_matches_by_type(new_matches)
    print(
        f"[CRON] {club_name_real}: baixadas={len(new_matches)} "
        f"liga={sync_summary.get('liga', 0)} copa={sync_summary.get('copa', 0)} amistoso={sync_summary.get('amistoso', 0)}"
    )

    supabase_matches = load_matches_supabase(club_id, limit=5000)
    matches = merge_match_lists_for_storage(club_id, supabase_matches, previous_matches, new_matches)

    stats = calc_club_stats(overall, info, matches)
    opponents = calc_opponent_avg(matches)
    ideal_team = build_ideal_team(apply_player_profiles_to_players(players, club_id), "3-5-2")
    mvp = max(players, key=lambda p: (_safe_int(p.get("mom")), _safe_float(p.get("rating")))) if players else None

    club_data = {
        "club": {
            "id": club_id,
            "name": club_name_real,
            "platform": plat,
            "synced_at": datetime.now().isoformat(),
        },
        "stats": stats,
        "players": players,
        "matches": matches,
        "opponents": opponents,
        "ideal_team": ideal_team,
        "mvp": mvp,
        "debug_matchtypes": debug_matchtypes,
        "matchtype_summary": summarize_matches_by_type(matches),
    }
    club_data = preserve_club_settings(club_data)

    save_club_supabase(club_data)
    save_players_supabase(club_id, players)
    save_matches_supabase(club_id, matches)

    supabase_after = load_matches_supabase(club_id, limit=5000)
    if supabase_after:
        matches = merge_match_lists_for_storage(club_id, supabase_after, matches)
        club_data["matches"] = matches
        club_data["stats"] = calc_club_stats(overall, info, matches)
        club_data["opponents"] = calc_opponent_avg(matches)
        club_data["ideal_team"] = build_ideal_team(apply_player_profiles_to_players(players, club_id), "3-5-2")
        club_data["matchtype_summary"] = summarize_matches_by_type(matches)
        save_club_supabase(club_data)

    save_cache(club_data)
    save_club_json_history(club_id, club_data)
    _save_matches_sqlite_best_effort(club_id, matches)
    _save_club_sqlite_best_effort(club_id, club_name_real, plat, club_data)

    log_sync_supabase(
        club_id=club_id,
        platform=plat,
        status="success",
        total_matches=len(matches),
        new_matches=len(new_matches),
        message="Sincronizacao automatica concluida",
        debug=debug_matchtypes,
    )

    return {
        "club_id": club_id,
        "club": club_name_real,
        "platform": plat,
        "success": True,
        "new_matches": len(new_matches),
        "total_matches": len(matches),
        "summary_new": sync_summary,
        "summary_total": summarize_matches_by_type(matches),
    }


def _extract_bearer_token(authorization: Optional[str]) -> str:
    auth = (authorization or "").strip()
    if auth.lower().startswith("bearer "):
        return auth.split(" ", 1)[1].strip()
    return auth


def _authorize_cron(secret: str = "", authorization: Optional[str] = None):
    expected = os.getenv("CRON_SECRET", "").strip()
    if not expected:
        raise HTTPException(503, "CRON_SECRET nao configurado no servidor")
    provided = (secret or _extract_bearer_token(authorization)).strip()
    if provided != expected:
        raise HTTPException(401, "Chave do cron invalida")


def run_auto_sync_for_admin_clubs(secret: str = "", authorization: Optional[str] = None, limit: int = 10):
    _authorize_cron(secret, authorization)
    if not get_supabase():
        raise HTTPException(503, "Supabase nao configurado")

    clubs = load_admin_clubs_for_cron(limit=limit)
    results = []
    for club in clubs:
        try:
            results.append(sync_club_for_auto_update(club))
        except Exception as e:
            club_id = str(club.get("club_id") or "")
            msg = f"Erro na sync automatica: {type(e).__name__}: {e}"
            print(f"[CRON] {club_id} {msg}")
            log_sync_supabase(
                club_id=club_id,
                platform=club.get("platform") or "common-gen5",
                status="error",
                total_matches=0,
                new_matches=0,
                message=msg,
                debug={"club": club},
            )
            results.append({
                "club_id": club_id,
                "club": club.get("name") or club.get("clube"),
                "success": False,
                "error": msg,
            })

    return {
        "success": True,
        "clubs_found": len(clubs),
        "clubs_synced": sum(1 for r in results if r.get("success")),
        "results": results,
    }


@app.get("/api/cron/auto-sync")
def cron_auto_sync_get(
    secret: str = Query(""),
    limit: int = Query(10, ge=1, le=25),
    authorization: Optional[str] = Header(None),
):
    """Sincroniza automaticamente apenas clubes que possuem admin ativo no Supabase."""
    return run_auto_sync_for_admin_clubs(secret=secret, authorization=authorization, limit=limit)


@app.post("/api/cron/auto-sync")
def cron_auto_sync_post(
    secret: str = Query(""),
    limit: int = Query(10, ge=1, le=25),
    authorization: Optional[str] = Header(None),
):
    """Versao POST do cron para chamadas manuais/externas."""
    return run_auto_sync_for_admin_clubs(secret=secret, authorization=authorization, limit=limit)

def _position_profile(position: str) -> str:
    pos = (position or "").lower()
    if pos in ("goalkeeper", "gk"):
        return "GK"
    if pos in ("defender", "cb", "lb", "rb", "lcb", "rcb", "rwb", "lwb"):
        return "DEF"
    if pos in ("midfielder", "cm", "cdm", "cam", "lm", "rm"):
        return "MID"
    if pos in ("forward", "st", "cf", "lw", "rw", "lf", "rf"):
        return "FWD"
    return "MID"


def _avg(values, default=0):
    vals = [float(v) for v in values if v is not None]
    return round(sum(vals) / len(vals), 2) if vals else default


def _safe_pct(value, total):
    return round((float(value) / max(float(total), 1)) * 100, 1) if total else 0


def build_estimated_heatmap(player, history):
    """Mapa de calor estimado por perfil estatistico, sem coordenadas reais da EA."""
    profile = _position_profile(player.get("position"))
    zones = {
        "def_left": 0, "def_center": 0, "def_right": 0,
        "mid_left": 0, "mid_center": 0, "mid_right": 0,
        "att_left": 0, "att_center": 0, "att_right": 0,
    }
    if profile == "GK":
        zones.update({"def_center": 70, "def_left": 20, "def_right": 20, "mid_center": 8})
    elif profile == "DEF":
        zones.update({"def_center": 45, "def_left": 28, "def_right": 28, "mid_center": 22})
    elif profile == "MID":
        zones.update({"mid_center": 55, "mid_left": 24, "mid_right": 24, "def_center": 16, "att_center": 18})
    else:
        zones.update({"att_center": 55, "att_left": 24, "att_right": 24, "mid_center": 18})

    for h in history:
        goals = float(h.get("goals", 0) or 0)
        assists = float(h.get("assists", 0) or 0)
        shots = float(h.get("shots", 0) or 0)
        tackles = float(h.get("tackles_made", 0) or 0)
        saves = float(h.get("saves", 0) or 0)
        clean = float(h.get("clean_sheet", 0) or 0)
        pos = (h.get("position") or player.get("position") or "").lower()
        zones["att_center"] += goals * 8 + shots * 2
        zones["att_left"] += assists * 3
        zones["att_right"] += assists * 3
        zones["mid_center"] += assists * 5 + float(h.get("pass_pct", 0) or 0) * 0.05
        zones["def_center"] += tackles * 3 + saves * 6 + clean * 5
        if "lb" in pos or "lm" in pos or "lw" in pos:
            zones["def_left"] += tackles * 2
            zones["mid_left"] += assists * 2 + shots
            zones["att_left"] += goals * 3 + shots
        elif "rb" in pos or "rm" in pos or "rw" in pos:
            zones["def_right"] += tackles * 2
            zones["mid_right"] += assists * 2 + shots
            zones["att_right"] += goals * 3 + shots
        else:
            zones["mid_center"] += tackles + assists

    max_val = max(zones.values()) if zones else 1
    return {
        "disclaimer": "Mapa de calor estimado por perfil estatistico; a API nao fornece coordenadas reais de campo.",
        "profile": profile,
        "zones": {k: round(min(1, v / max(max_val, 1)), 3) for k, v in zones.items()},
    }


def _is_quit_match_py(match: dict) -> bool:
    if str((match or {}).get("match_type") or "").lower() != "amistoso":
        return False
    players = (match or {}).get("players_ratings") or []
    rated = []
    for p in players:
        try:
            v = float((p or {}).get("rating") or 0)
        except Exception:
            v = 0
        if v > 0:
            rated.append(v)
    if len(rated) < 3:
        return False
    avg = sum(rated) / len(rated)
    below_six = len([v for v in rated if v < 6])
    low_or_flat = len([v for v in rated if v <= 6.1])
    mostly_low = (below_six / len(rated)) >= 0.55 or (low_or_flat / len(rated)) >= 0.75
    almost_all_flat = avg <= 6.15 and low_or_flat >= max(3, int(len(rated) * 0.7 + 0.999))
    low_activity = sum(
        _safe_int((p or {}).get("goals")) + _safe_int((p or {}).get("assists")) +
        _safe_int((p or {}).get("shots")) + _safe_int((p or {}).get("tackles_made")) +
        _safe_int((p or {}).get("saves"))
        for p in players
    ) <= max(2, len(rated) * 0.35)
    return mostly_low or almost_all_flat or (avg <= 6.05 and low_activity)


def _is_ignored_match_py(match: dict) -> bool:
    if not isinstance(match, dict):
        return False
    if bool(match.get("ignored")) or bool(match.get("is_ignored")) or bool(match.get("desconsiderada")):
        return True
    status = str(match.get("manual_status") or "").strip().lower()
    return status in ("desconsiderada", "desconsiderado", "ignorada", "ignorado", "invalidada", "invalidado")


def _filter_matches_for_scope(matches: list, match_type: str = "todos", period: str = "todos", match_status: str = "todas") -> list:
    wanted_type = (match_type or "todos").lower()
    wanted_period = (period or "todos").lower()
    wanted_status = (match_status or "todas").lower()
    out = sorted(
        [m for m in (matches or []) if isinstance(m, dict)],
        key=lambda m: _safe_int(m.get("timestamp") or m.get("match_timestamp")),
        reverse=True,
    )
    if wanted_type != "todos":
        out = [m for m in out if str(m.get("match_type") or "").lower() == wanted_type]
    if wanted_status in ("desconsideradas", "desconsiderada", "ignoradas", "invalidas"):
        out = [m for m in out if _is_ignored_match_py(m)]
    else:
        out = [m for m in out if not _is_ignored_match_py(m)]
        if wanted_status == "quitadas":
            out = [m for m in out if _is_quit_match_py(m)]
        elif wanted_status != "todas":
            out = [m for m in out if not _is_quit_match_py(m)]
    if wanted_period == "todos":
        return out
    if wanted_period.startswith("ult"):
        try:
            digits = "".join(ch for ch in wanted_period if ch.isdigit())
            return out[:max(0, int(digits or 0))]
        except Exception:
            return out
    now = int(time.time())
    if wanted_period == "semana":
        cutoff = now - 7 * 86400
        return [m for m in out if _safe_int(m.get("timestamp") or m.get("match_timestamp")) >= cutoff]
    if wanted_period == "mes" or wanted_period.startswith("mes:"):
        # "mes" continua significando o mês corrente; "mes:AAAA-MM" permite
        # que a interface consulte qualquer mês salvo no histórico.
        now_dt = datetime.now(BR_TZ)
        target_year, target_month = now_dt.year, now_dt.month
        if wanted_period.startswith("mes:"):
            try:
                year_str, month_str = wanted_period.split(":", 1)[1].split("-", 1)
                target_year, target_month = int(year_str), int(month_str)
                if not 1 <= target_month <= 12:
                    raise ValueError("mês inválido")
            except (ValueError, TypeError):
                return []
        return [
            m for m in out
            if (lambda dt: dt.year == target_year and dt.month == target_month)(
                datetime.fromtimestamp(_safe_int(m.get("timestamp") or m.get("match_timestamp")), BR_TZ)
            )
        ]
    return out


# Inicio de cada edicao do jogo (acesso antecipado, 20h de Brasilia = 23h UTC).
FC_EDITION_STARTS = [("fc25", 0), ("fc26", 1758236400), ("fc27", 1789686000)]


def _match_edition_key(m: dict) -> str:
    ts = _safe_int((m or {}).get("timestamp") or (m or {}).get("match_timestamp"))
    if not ts:
        return ""
    key = FC_EDITION_STARTS[0][0]
    for k, start in FC_EDITION_STARTS:
        if ts >= start:
            key = k
    return key


def _pos_family_py(pos) -> str:
    pos = str(pos or "").strip().lower()
    if pos in ("goalkeeper", "gk", "gol", "goleiro"):
        return "GK"
    if pos in ("defender", "def", "cb", "zagueiro", "zag", "lb", "rb", "lwb", "rwb", "lateral"):
        return "DEF"
    if pos in ("forward", "fwd", "atacante", "st", "cf", "lw", "rw", "lf", "rf", "ponta"):
        return "FWD"
    return "MID"


def build_player_analytics(player_name, cache, match_type="todos", period="todos", match_status="todas", edition="todas", position="TODAS"):
    """Gera pacote analitico profissional do jogador a partir do cache local."""
    if not cache:
        raise HTTPException(404, "Sincronize um clube primeiro")
    pname = player_name.strip().lower()
    players = cache.get("players", [])
    player = next((p for p in players if p.get("name", "").lower() == pname), None)

    wanted_match_type = (match_type or "todos").lower()
    wanted_period = (period or "todos").lower()
    wanted_status = (match_status or "todas").lower()
    wanted_edition = (edition or "todas").lower()
    wanted_position = (position or "TODAS").upper()
    base_matches = cache.get("matches", [])
    if wanted_edition != "todas":
        base_matches = [m for m in base_matches if isinstance(m, dict) and _match_edition_key(m) == wanted_edition]
    scoped_matches = _filter_matches_for_scope(base_matches, wanted_match_type, wanted_period, wanted_status)
    history = []
    for m in scoped_matches:
        for pr in (m.get("players_ratings") or []):
            if wanted_position != "TODAS" and _pos_family_py(pr.get("pos") or pr.get("position")) != wanted_position:
                continue
            if pr.get("name", "").lower() == pname:
                history.append({
                    "match_id": m.get("match_id"), "opponent": m.get("opponent"), "date": (format_match_date_br(m.get("timestamp")) if m.get("timestamp") else m.get("date")),
                    "timestamp": int(m.get("timestamp", 0) or 0), "score": m.get("score"), "result": m.get("result"),
                    "match_type": m.get("match_type", "liga"), "position": pr.get("pos"),
                    "rating": float(pr.get("rating", 0) or 0),
                    "sofi_rating": float(pr.get("sofi_rating", pr.get("rating", 0)) or 0),
                    "goals": int(pr.get("goals", 0) or 0), "assists": int(pr.get("assists", 0) or 0),
                    "shots": int(pr.get("shots", 0) or 0), "passes_made": int(pr.get("passes_made", 0) or 0),
                    "pass_pct": float(pr.get("pass_pct", 0) or 0), "tackles_made": int(pr.get("tackles_made", 0) or 0),
                    "tackle_pct": float(pr.get("tackle_pct", 0) or 0), "saves": int(pr.get("saves", 0) or 0),
                    "clean_sheet": int(pr.get("clean_sheet", 0) or 0), "red": int(pr.get("red", 0) or 0),
                    "mom": int(pr.get("mom", 0) or 0),
                    "team_goals_against": _safe_int(m.get("goals_against")),
                    "goals_conceded": pr.get("goals_conceded"),
                    "clean_sheet_gk": pr.get("clean_sheet_gk"),
                    "seconds_played": pr.get("seconds_played"),
                    "seconds_idle": pr.get("seconds_idle"),
                    "left_early": pr.get("left_early"),
                })
                break

    history.sort(key=lambda x: x.get("timestamp", 0), reverse=True)
    if not history:
        print(f"[ANALYTICS] Jogador sem dados suficientes no clube/filtro atual: {player_name}")

    games = len(history)
    ratings = [h["rating"] for h in history]
    sofi = [h["sofi_rating"] for h in history]
    goals = sum(h["goals"] for h in history)
    assists = sum(h["assists"] for h in history)
    shots = sum(h["shots"] for h in history)
    tackles = sum(h["tackles_made"] for h in history)
    saves = sum(h["saves"] for h in history)
    clean_sheets = sum(h["clean_sheet"] for h in history)
    moms = sum(1 for h in history if h.get("mom"))
    reds = sum(h["red"] for h in history)

    # Todas as metricas de elenco/ranking abaixo vêm SOMENTE das partidas salvas do clube atual.
    # Nao usa games/goals globais de members/career/stats, porque esses numeros podem incluir outros clubes.
    club_player_rows = {}
    for m in scoped_matches:
        for pr in (m.get("players_ratings") or []):
            nm = pr.get("name") or "Unknown"
            row = club_player_rows.setdefault(nm, {
                "name": nm, "position": pr.get("pos") or "?", "games": 0,
                "rating_sum": 0.0, "sofi_sum": 0.0, "goals": 0, "assists": 0, "shots": 0,
                "pass_pct_sum": 0.0, "tackle_pct_sum": 0.0, "mom": 0,
            })
            row["games"] += 1
            row["position"] = pr.get("pos") or row["position"]
            row["rating_sum"] += float(pr.get("rating", 0) or 0)
            row["sofi_sum"] += float(pr.get("sofi_rating", pr.get("rating", 0)) or 0)
            row["goals"] += int(pr.get("goals", 0) or 0)
            row["assists"] += int(pr.get("assists", 0) or 0)
            row["shots"] += int(pr.get("shots", 0) or 0)
            row["pass_pct_sum"] += float(pr.get("pass_pct", 0) or 0)
            row["tackle_pct_sum"] += float(pr.get("tackle_pct", 0) or 0)
            row["mom"] += int(pr.get("mom", 0) or 0)

    club_players = []
    for row in club_player_rows.values():
        gp = max(int(row.get("games", 0) or 0), 1)
        club_players.append({
            "name": row["name"],
            "position": row.get("position") or "?",
            "games": row["games"],
            "rating": round(row["rating_sum"] / gp, 2),
            "sofi_rating": round(row["sofi_sum"] / gp, 2),
            "goals": row["goals"],
            "assists": row["assists"],
            "shots": row["shots"],
            "pass_pct": round(row["pass_pct_sum"] / gp, 1),
            "tackle_pct": round(row["tackle_pct_sum"] / gp, 1),
            "mom": row["mom"],
            "goals_per_game": round(row["goals"] / gp, 2),
            "assists_per_game": round(row["assists"] / gp, 2),
        })

    player_club = next((p for p in club_players if p.get("name", "").lower() == pname), None)
    if player_club:
        base_player = player or {"name": player_club.get("name", player_name), "position": player_club.get("position", "?"), "rating": player_club.get("rating", 0)}
        member_stats = dict(base_player)
        player = {**base_player, **player_club, "member_stats": member_stats, "ea_global_games": base_player.get("games"), "club_games": player_club.get("games", 0)}
    elif player:
        member_stats = dict(player)
        player = {**player, "member_stats": member_stats, "games": 0, "club_games": 0, "ea_global_games": player.get("games")}
    else:
        raise HTTPException(404, f"Jogador '{player_name}' sem partidas no clube/filtro atual")

    team_rating_avg = _avg([p.get("rating", 0) for p in club_players], 0)
    team_goal_avg = _avg([p.get("goals_per_game", 0) for p in club_players], 0)
    ranking = sorted(club_players, key=lambda p: float(p.get("rating", 0) or 0), reverse=True)
    rank_position = next((i + 1 for i, p in enumerate(ranking) if p.get("name", "").lower() == pname), None)

    recent_asc = sorted(history[:8], key=lambda x: x.get("timestamp", 0))
    first_half = recent_asc[:max(1, len(recent_asc)//2)]
    second_half = recent_asc[max(1, len(recent_asc)//2):]
    delta = _avg([h["sofi_rating"] for h in second_half], 0) - _avg([h["sofi_rating"] for h in first_half], 0) if len(recent_asc) >= 4 else 0
    trend = "subindo" if delta >= 0.25 else "caindo" if delta <= -0.25 else "estavel"

    best_match = max(history, key=lambda h: h["sofi_rating"], default=None)
    worst_match = min(history, key=lambda h: h["sofi_rating"], default=None)
    by_opp = {}
    for h in history:
        by_opp.setdefault(h.get("opponent") or "Adversario", []).append(h["sofi_rating"])
    opponent_perf = [{"opponent": opp, "games": len(vals), "avg_sofi": round(sum(vals) / len(vals), 2)} for opp, vals in by_opp.items()]

    offensive_impact = goals * 8 + assists * 6 + shots * 1.2
    defensive_impact = tackles * 2 + _avg([h["tackle_pct"] for h in history], 0) * 0.2 + clean_sheets * 4 + saves * 3
    consistency_std = pstdev(sofi) if len(sofi) > 1 else 0
    consistency = max(0, 100 - consistency_std * 18)
    regularity = _safe_pct(sum(1 for r in ratings if r >= 7), games)
    clutch = moms * 8 + sum((h["goals"] + h["assists"]) * 3 for h in history if h.get("result") == "V")
    risk = reds * 12 + sum(1 for r in ratings if r < 6) * 4
    # Nota analitica calibrada para leitura humana: a base principal e a nota media EA/Sofi.
    # Impactos ofensivos/defensivos, regularidade e risco ajustam a nota, mas nao destroem um bom rating.
    base_rating_score = ((_avg(ratings, 0) + _avg(sofi, 0)) / 2) * 10
    impact_bonus = min(8, offensive_impact / max(games, 1) * 0.9) + min(8, defensive_impact / max(games, 1) * 0.65)
    consistency_bonus = (consistency - 70) * 0.08
    regularity_bonus = (regularity - 50) * 0.08
    clutch_bonus = min(5, clutch / max(games, 1) * 0.8)
    risk_penalty = min(10, risk / max(games, 1) * 1.2)
    sample_penalty = 4 if games and games < 5 else 0
    analytic_score = base_rating_score + impact_bonus + consistency_bonus + regularity_bonus + clutch_bonus - risk_penalty - sample_penalty
    analytic_score = round(max(0, min(100, analytic_score)), 1)

    radar = {
        "Finalizacao": round(min(100, (goals / max(games, 1)) * 45 + (shots / max(games, 1)) * 8), 1),
        "Criacao": round(min(100, (assists / max(games, 1)) * 55 + _avg([h["pass_pct"] for h in history], 0) * 0.25), 1),
        "Passe": round(min(100, _avg([h["pass_pct"] for h in history], player.get("pass_pct", 0))), 1),
        "Defesa": round(min(100, (tackles / max(games, 1)) * 18 + _avg([h["tackle_pct"] for h in history], 0) * 0.45 + saves * 2), 1),
        "Consistencia": round(consistency, 1),
        "Decisao": round(min(100, regularity * 0.45 + clutch * 2), 1),
    }

    analytics = {
        "player": player,
        "games_with_history": games,
        "scope": {"club_id": (cache.get("club") or {}).get("id"), "match_type": wanted_match_type, "period": wanted_period, "status": wanted_status, "label": "clube atual"},
        "history": history,
        "series": list(reversed(history)),
        "averages": {
            "rating": _avg(ratings, player.get("rating", 0)), "sofi_rating": _avg(sofi, player.get("rating", 0)),
            "goals_per_game": round(goals / max(games, 1), 2), "assists_per_game": round(assists / max(games, 1), 2),
            "shots_per_game": round(shots / max(games, 1), 2), "passes_pct": _avg([h["pass_pct"] for h in history], player.get("pass_pct", 0)),
            "tackle_pct": _avg([h["tackle_pct"] for h in history], player.get("tackle_pct", 0)), "tackles_per_game": round(tackles / max(games, 1), 2),
            "saves_per_game": round(saves / max(games, 1), 2),
        },
        "totals": {"goals": goals, "assists": assists, "shots": shots, "tackles": tackles, "moms": moms, "red_cards": reds, "clean_sheets": clean_sheets, "saves": saves},
        "advanced": {"offensive_impact": round(offensive_impact, 1), "defensive_impact": round(defensive_impact, 1), "consistency": round(consistency, 1), "regularity": regularity, "clutch_score": round(clutch, 1), "risk": round(risk, 1), "analytic_score": analytic_score, "radar": radar},
        "ranking": {"position": rank_position, "total_players": len(club_players), "rating_rank_label": f"{rank_position}/{len(club_players)}" if rank_position else "-"},
        "team_comparison": {"team_avg_rating": team_rating_avg, "team_scope": "clube_atual", "player_vs_team_rating": round(float(player.get("rating", 0) or 0) - team_rating_avg, 2), "team_avg_goals_per_game": team_goal_avg, "player_vs_team_goals_per_game": round(float(player.get("goals_per_game", 0) or 0) - team_goal_avg, 2)},
        "trend": {"status": trend, "delta_recent_sofi": round(delta, 2)},
        "best_match": best_match,
        "worst_match": worst_match,
        "best_opponent": max(opponent_perf, key=lambda x: x["avg_sofi"], default=None),
        "worst_opponent": min(opponent_perf, key=lambda x: x["avg_sofi"], default=None),
        "heatmap": build_estimated_heatmap(player, history),
        "scout_report": None,
    }
    detail_games = games
    club_total_games = int(float(player.get("ea_global_games") or player.get("games") or detail_games or 0))
    use_member_totals = wanted_match_type == "todos" and wanted_period == "todos" and wanted_status == "todas" and club_total_games > detail_games
    if use_member_totals:
        member = player.get("member_stats") or player
        has_shot_stats = bool(member.get("has_shot_stats"))
        has_pass_stats = bool(member.get("has_pass_stats"))
        has_tackle_stats = bool(member.get("has_tackle_stats"))
        analytics["club_total_games"] = club_total_games
        analytics["detail_games"] = detail_games
        analytics["uses_member_totals"] = True
        analytics["display_averages"] = {
            "rating": round(float(member.get("rating", player.get("rating", 0)) or 0), 2),
            "sofi_rating": round(float(analytics["averages"].get("sofi_rating", member.get("rating", 0)) or member.get("rating", 0) or 0), 2),
            "goals_per_game": round(float(member.get("goals_per_game", 0) or 0), 2),
            "assists_per_game": round(float(member.get("assists_per_game", 0) or 0), 2),
            "shots_per_game": round(float(member.get("shots", 0) or 0) / max(club_total_games, 1), 2) if has_shot_stats else None,
            "passes_pct": round(float(member.get("pass_pct", 0) or 0), 1) if has_pass_stats else None,
            "tackle_pct": round(float(member.get("tackle_pct", 0) or 0), 1) if has_tackle_stats else None,
            "tackles_per_game": round(float(member.get("tackles_made", 0) or 0) / max(club_total_games, 1), 2) if has_tackle_stats else None,
            "saves_per_game": round(float(analytics["totals"].get("saves", 0) or 0) / max(detail_games, 1), 2) if detail_games else 0,
        }
        analytics["display_totals"] = {
            "goals": int(member.get("goals", 0) or 0),
            "assists": int(member.get("assists", 0) or 0),
            "shots": int(member.get("shots", 0) or 0) if has_shot_stats else None,
            "tackles": int(member.get("tackles_made", 0) or 0) if has_tackle_stats else None,
            "moms": int(member.get("mom", 0) or 0),
            "red_cards": int(analytics["totals"].get("red_cards", 0) or 0),
            "clean_sheets": int(analytics["totals"].get("clean_sheets", 0) or 0),
            "saves": int(analytics["totals"].get("saves", 0) or 0),
        }
        analytics["member_stats_used"] = True
        analytics["unavailable_member_stats"] = {
            "shots": not has_shot_stats,
            "passes": not has_pass_stats,
            "tackles": not has_tackle_stats,
        }
    else:
        analytics["club_total_games"] = detail_games
        analytics["detail_games"] = detail_games
        analytics["uses_member_totals"] = False
        analytics["display_averages"] = analytics["averages"]
        analytics["display_totals"] = analytics["totals"]
    analytics["scout_report"] = generate_player_scout_report_offline(analytics)
    return analytics


def _market_norm(value: str) -> str:
    text = _strip_accents(str(value or "")).lower().strip()
    text = "".join(ch if ch.isalnum() or ch in "_- " else " " for ch in text)
    return " ".join(text.split())


def _market_name_matches(candidate: str, query: str) -> bool:
    cand = _market_norm(candidate)
    q = _market_norm(query)
    if not cand or not q:
        return False
    if cand == q or cand.replace(" ", "") == q.replace(" ", ""):
        return True
    return len(q) >= 3 and (q in cand or cand in q)


def _market_empty_club(club_id: str, club_name: str = "") -> dict:
    return {
        "club_id": str(club_id or "sem-clube"),
        "club_name": club_name or "Clube",
        "player_name": "",
        "position": "-",
        "games": 0,
        "member_games": 0,
        "wins": 0,
        "draws": 0,
        "losses": 0,
        "rating_sum": 0.0,
        "sofi_sum": 0.0,
        "rating_count": 0,
        "sofi_count": 0,
        "goals": 0,
        "assists": 0,
        "shots": 0,
        "passes_made": 0,
        "pass_pct_sum": 0.0,
        "pass_pct_count": 0,
        "tackles_made": 0,
        "tackle_pct_sum": 0.0,
        "tackle_pct_count": 0,
        "saves": 0,
        "clean_sheets": 0,
        "moms": 0,
        "reds": 0,
        "last_timestamp": 0,
        "history": [],
        "member_totals": {},
    }


def _market_finalize(payload: dict, query: str, source: str) -> dict:
    clubs = []
    totals = _market_empty_club("total", "Carreira")
    best_name = {}
    positions = {}
    for row in payload.values():
        games = int(row.get("games") or 0)
        member_games = int(row.get("member_games") or 0)
        sample_games = games or member_games
        if row.get("player_name"):
            best_name[row["player_name"]] = best_name.get(row["player_name"], 0) + max(sample_games, 1)
        if row.get("position") and row.get("position") != "-":
            positions[row["position"]] = positions.get(row["position"], 0) + max(sample_games, 1)
        if games:
            totals["games"] += games
            totals["wins"] += int(row.get("wins") or 0)
            totals["draws"] += int(row.get("draws") or 0)
            totals["losses"] += int(row.get("losses") or 0)
            totals["rating_sum"] += float(row.get("rating_sum") or 0)
            totals["sofi_sum"] += float(row.get("sofi_sum") or 0)
            totals["rating_count"] += int(row.get("rating_count") or 0)
            totals["sofi_count"] += int(row.get("sofi_count") or 0)
            totals["pass_pct_sum"] += float(row.get("pass_pct_sum") or 0)
            totals["pass_pct_count"] += int(row.get("pass_pct_count") or 0)
            totals["tackle_pct_sum"] += float(row.get("tackle_pct_sum") or 0)
            totals["tackle_pct_count"] += int(row.get("tackle_pct_count") or 0)
            totals["saves"] += int(row.get("saves") or 0)
            totals["clean_sheets"] += int(row.get("clean_sheets") or 0)
            totals["reds"] += int(row.get("reds") or 0)
            totals["last_timestamp"] = max(int(totals.get("last_timestamp") or 0), int(row.get("last_timestamp") or 0))
        totals["member_games"] += member_games
        for key in ("goals", "assists", "shots", "passes_made", "tackles_made", "moms"):
            totals[key] += int(row.get(key) or 0)
        clubs.append(row)

    def compact(row: dict) -> dict:
        games = int(row.get("games") or 0)
        member_games = int(row.get("member_games") or 0)
        rating_count = int(row.get("rating_count") or 0)
        sofi_count = int(row.get("sofi_count") or 0)
        pass_count = int(row.get("pass_pct_count") or 0)
        tackle_count = int(row.get("tackle_pct_count") or 0)
        used_games = games or member_games
        goals = int(row.get("goals") or 0)
        assists = int(row.get("assists") or 0)
        shots = int(row.get("shots") or 0)
        out = {
            "club_id": row.get("club_id"),
            "club_name": row.get("club_name") or "Clube",
            "player_name": row.get("player_name") or "",
            "position": row.get("position") or "-",
            "games": games,
            "member_games": member_games,
            "sample_games": used_games,
            "wins": int(row.get("wins") or 0),
            "draws": int(row.get("draws") or 0),
            "losses": int(row.get("losses") or 0),
            "win_rate": _safe_pct(row.get("wins") or 0, games),
            "avg_rating": round(float(row.get("rating_sum") or 0) / max(rating_count, 1), 2) if rating_count else 0,
            "avg_sofi": round(float(row.get("sofi_sum") or 0) / max(sofi_count, 1), 2) if sofi_count else 0,
            "goals": goals,
            "assists": assists,
            "goal_involvements": goals + assists,
            "shots": shots,
            "passes_made": int(row.get("passes_made") or 0),
            "pass_pct": round(float(row.get("pass_pct_sum") or 0) / max(pass_count, 1), 1) if pass_count else 0,
            "tackles_made": int(row.get("tackles_made") or 0),
            "tackle_pct": round(float(row.get("tackle_pct_sum") or 0) / max(tackle_count, 1), 1) if tackle_count else 0,
            "saves": int(row.get("saves") or 0),
            "clean_sheets": int(row.get("clean_sheets") or 0),
            "moms": int(row.get("moms") or 0),
            "reds": int(row.get("reds") or 0),
            "goals_per_game": round(goals / max(used_games, 1), 2) if used_games else 0,
            "assists_per_game": round(assists / max(used_games, 1), 2) if used_games else 0,
            "shots_per_game": round(shots / max(used_games, 1), 2) if used_games else 0,
            "last_timestamp": int(row.get("last_timestamp") or 0),
            "last_date": format_match_date_br(row.get("last_timestamp")) if row.get("last_timestamp") else "-",
            "history": sorted(row.get("history") or [], key=lambda h: _safe_int(h.get("timestamp")), reverse=True)[:80],
            "member_totals": row.get("member_totals") or {},
        }
        return out

    compact_clubs = [compact(c) for c in clubs]
    compact_clubs.sort(key=lambda c: (int(c.get("sample_games") or 0), int(c.get("games") or 0), float(c.get("avg_sofi") or c.get("avg_rating") or 0)), reverse=True)
    compact_totals = compact(totals)
    compact_totals["club_id"] = "total"
    compact_totals["club_name"] = "Carreira"
    compact_totals["player_name"] = max(best_name.items(), key=lambda x: x[1])[0] if best_name else query
    compact_totals["position"] = max(positions.items(), key=lambda x: x[1])[0] if positions else "-"
    recent = []
    for c in compact_clubs:
        for h in c.get("history") or []:
            recent.append({**h, "club_id": c.get("club_id"), "club_name": c.get("club_name")})
    recent.sort(key=lambda h: _safe_int(h.get("timestamp")), reverse=True)
    return {
        "query": query,
        "source": source,
        "player_name": compact_totals["player_name"],
        "totals": compact_totals,
        "clubs": compact_clubs,
        "recent_matches": recent[:120],
    }


def build_market_analysis_from_cache(player_name: str, cache: dict) -> dict:
    club = (cache or {}).get("club") or {}
    club_id = str(club.get("id") or "cache")
    club_name = club.get("name") or "Clube atual"
    rows = {club_id: _market_empty_club(club_id, club_name)}
    row = rows[club_id]
    for p in (cache or {}).get("players") or []:
        if _market_name_matches(p.get("name"), player_name):
            row["player_name"] = p.get("name") or player_name
            row["position"] = p.get("position") or row["position"]
            row["member_games"] = max(row["member_games"], _safe_int(p.get("games")))
            for key in ("goals", "assists", "shots", "passes_made", "tackles_made", "mom"):
                target = "moms" if key == "mom" else key
                row[target] = max(_safe_int(row.get(target)), _safe_int(p.get(key)))
            if p.get("rating") is not None:
                row["rating_sum"] += _safe_float(p.get("rating"))
                row["rating_count"] += 1
            row["member_totals"] = p
            break
    for m in (cache or {}).get("matches") or []:
        for pr in m.get("players_ratings") or []:
            if not _market_name_matches(pr.get("name"), player_name):
                continue
            row["player_name"] = pr.get("name") or row.get("player_name") or player_name
            row["position"] = pr.get("pos") or pr.get("position") or row.get("position") or "-"
            row["games"] += 1
            if m.get("result") == "V":
                row["wins"] += 1
            elif m.get("result") == "E":
                row["draws"] += 1
            elif m.get("result") == "D":
                row["losses"] += 1
            ts = _safe_int(m.get("timestamp"))
            row["last_timestamp"] = max(_safe_int(row.get("last_timestamp")), ts)
            for key in ("goals", "assists", "shots", "passes_made", "tackles_made", "saves", "clean_sheet", "red"):
                target = "clean_sheets" if key == "clean_sheet" else "reds" if key == "red" else key
                row[target] += _safe_int(pr.get(key))
            row["moms"] += 1 if _safe_int(pr.get("mom")) else 0
            if pr.get("rating") is not None:
                row["rating_sum"] += _safe_float(pr.get("rating"))
                row["rating_count"] += 1
            sofi = pr.get("sofi_rating", pr.get("rating"))
            if sofi is not None:
                row["sofi_sum"] += _safe_float(sofi)
                row["sofi_count"] += 1
            if pr.get("pass_pct") is not None:
                row["pass_pct_sum"] += _safe_float(pr.get("pass_pct"))
                row["pass_pct_count"] += 1
            if pr.get("tackle_pct") is not None:
                row["tackle_pct_sum"] += _safe_float(pr.get("tackle_pct"))
                row["tackle_pct_count"] += 1
            row["history"].append({
                "match_id": m.get("match_id"),
                "timestamp": ts,
                "date": format_match_date_br(ts) if ts else m.get("date"),
                "time": format_match_time_br(ts) if ts else "",
                "opponent": m.get("opponent"),
                "score": m.get("score"),
                "result": m.get("result"),
                "match_type": m.get("match_type"),
                "position": pr.get("pos") or pr.get("position"),
                "rating": _safe_float(pr.get("rating")),
                "sofi_rating": _safe_float(pr.get("sofi_rating", pr.get("rating"))),
                "goals": _safe_int(pr.get("goals")),
                "assists": _safe_int(pr.get("assists")),
                "shots": _safe_int(pr.get("shots")),
                "pass_pct": _safe_float(pr.get("pass_pct")),
                "tackle_pct": _safe_float(pr.get("tackle_pct")),
            })
            break
    rows = {k: v for k, v in rows.items() if v.get("games") or v.get("member_games")}
    return _market_finalize(rows, player_name, "cache")


def build_market_analysis_live_ea(player_name: str, club_name: str, platform: str = "auto") -> dict:
    q = str(player_name or "").strip()
    club_query = str(club_name or "").strip()
    if len(q) < 2 or len(club_query) < 2:
        raise HTTPException(400, "Informe usuario e clube atual para buscar ao vivo na EA")
    search = ea_client.search_club(club_query, platform or "auto")
    if not search or not search.get("success"):
        raise HTTPException(404, f"Clube '{club_name}' nao encontrado na EA")
    club_id = str(search.get("clubId") or "")
    plat = search.get("platform") or "common-gen5"
    club_real_name = search.get("name") or club_name
    row = _market_empty_club(club_id, club_real_name)

    members_raw = ea_client.members(club_id, plat)
    players = parse_players(members_raw)
    member = next((p for p in players if _market_name_matches(p.get("name"), q)), None)
    if member:
        row["player_name"] = member.get("name") or q
        row["position"] = member.get("position") or row["position"]
        row["member_games"] = _safe_int(member.get("games"))
        row["goals"] = _safe_int(member.get("goals"))
        row["assists"] = _safe_int(member.get("assists"))
        row["shots"] = _safe_int(member.get("shots"))
        row["passes_made"] = _safe_int(member.get("passes_made"))
        row["tackles_made"] = _safe_int(member.get("tackles_made"))
        row["moms"] = _safe_int(member.get("mom"))
        row["member_totals"] = member
        if member.get("rating") is not None:
            row["rating_sum"] += _safe_float(member.get("rating"))
            row["rating_count"] += 1
        if member.get("pass_pct") is not None:
            row["pass_pct_sum"] += _safe_float(member.get("pass_pct"))
            row["pass_pct_count"] += 1
        if member.get("tackle_pct") is not None:
            row["tackle_pct_sum"] += _safe_float(member.get("tackle_pct"))
            row["tackle_pct_count"] += 1

    raw_matches = []
    for match_type in ("leagueMatch", "club_private", "club_private cupMatch", "cupMatch"):
        try:
            got = ea_client.matches(club_id, match_type, plat, max_count=100)
            if isinstance(got, list):
                for item in got:
                    if isinstance(item, dict):
                        item["_origin"] = match_type
                        raw_matches.append(item)
        except Exception as e:
            print(f"[MERCADO] Aviso ao buscar partidas EA {match_type}: {type(e).__name__}: {e}")
    parsed_matches = parse_matches(raw_matches, club_id)
    seen_matches = set()
    for m in parsed_matches:
        mid = str(m.get("match_id") or "")
        if mid and mid in seen_matches:
            continue
        if mid:
            seen_matches.add(mid)
        found = None
        for pr in m.get("players_ratings") or []:
            if _market_name_matches(pr.get("name"), q):
                found = pr
                break
        if not found:
            continue
        row["player_name"] = found.get("name") or row.get("player_name") or q
        row["position"] = found.get("pos") or found.get("position") or row.get("position") or "-"
        row["games"] += 1
        if m.get("result") == "V":
            row["wins"] += 1
        elif m.get("result") == "E":
            row["draws"] += 1
        elif m.get("result") == "D":
            row["losses"] += 1
        ts = _safe_int(m.get("timestamp"))
        row["last_timestamp"] = max(_safe_int(row.get("last_timestamp")), ts)
        for key in ("goals", "assists", "shots", "passes_made", "tackles_made", "saves", "clean_sheet", "red"):
            target = "clean_sheets" if key == "clean_sheet" else "reds" if key == "red" else key
            row[target] += _safe_int(found.get(key))
        row["moms"] += 1 if _safe_int(found.get("mom")) else 0
        if found.get("rating") is not None:
            row["rating_sum"] += _safe_float(found.get("rating"))
            row["rating_count"] += 1
        if found.get("sofi_rating") is not None:
            row["sofi_sum"] += _safe_float(found.get("sofi_rating"))
            row["sofi_count"] += 1
        if found.get("pass_pct") is not None:
            row["pass_pct_sum"] += _safe_float(found.get("pass_pct"))
            row["pass_pct_count"] += 1
        if found.get("tackle_pct") is not None:
            row["tackle_pct_sum"] += _safe_float(found.get("tackle_pct"))
            row["tackle_pct_count"] += 1
        row["history"].append({
            "match_id": m.get("match_id"),
            "timestamp": ts,
            "date": format_match_date_br(ts) if ts else m.get("date"),
            "time": format_match_time_br(ts) if ts else m.get("time"),
            "opponent": m.get("opponent"),
            "score": m.get("score"),
            "result": m.get("result"),
            "match_type": m.get("match_type"),
            "position": found.get("pos") or found.get("position"),
            "rating": _safe_float(found.get("rating")),
            "sofi_rating": _safe_float(found.get("sofi_rating", found.get("rating"))),
            "goals": _safe_int(found.get("goals")),
            "assists": _safe_int(found.get("assists")),
            "shots": _safe_int(found.get("shots")),
            "pass_pct": _safe_float(found.get("pass_pct")),
            "tackle_pct": _safe_float(found.get("tackle_pct")),
        })

    if not row.get("games") and not row.get("member_games"):
        raise HTTPException(404, f"Jogador '{player_name}' nao encontrado no clube '{club_real_name}' pela EA")
    result = _market_finalize({club_id: row}, q, "ea_api")
    result["live_club"] = {"club_id": club_id, "club_name": club_real_name, "platform": plat}
    return result


def build_market_analysis_supabase(player_name: str, club_name: str = "", platform: str = "auto") -> dict:
    q = str(player_name or "").strip()
    if len(q) < 2:
        raise HTTPException(400, "Informe pelo menos 2 caracteres do usuario")
    sb = get_supabase()
    if not sb:
        cache = load_cache()
        result = build_market_analysis_from_cache(q, cache)
        if not result.get("clubs"):
            if club_name:
                return build_market_analysis_live_ea(q, club_name, platform)
            raise HTTPException(404, "Supabase indisponivel e jogador nao encontrado no cache atual")
        return result

    like = f"%{q}%"
    try:
        mp_resp = (
            sb.table("match_players")
            .select("match_id,club_id,player_name,position,rating,sofi_rating,goals,assists,shots,passes_made,pass_pct,tackles_made,tackle_pct,saves,clean_sheet,red,mom,data,updated_at")
            .ilike("player_name", like)
            .limit(5000)
            .execute()
        )
        match_player_rows = [r for r in (getattr(mp_resp, "data", None) or []) if isinstance(r, dict) and _market_name_matches(r.get("player_name"), q)]
    except Exception as e:
        print(f"[MERCADO] Erro ao buscar match_players: {type(e).__name__}: {e}")
        match_player_rows = []

    try:
        p_resp = (
            sb.table("players")
            .select("club_id,name,position,games,rating,goals,assists,shots,passes_made,pass_pct,tackles_made,tackle_pct,mom,goals_per_game,assists_per_game,data,updated_at")
            .ilike("name", like)
            .limit(500)
            .execute()
        )
        member_rows = [r for r in (getattr(p_resp, "data", None) or []) if isinstance(r, dict) and _market_name_matches(r.get("name"), q)]
    except Exception as e:
        print(f"[MERCADO] Erro ao buscar players: {type(e).__name__}: {e}")
        member_rows = []

    match_ids = sorted({str(r.get("match_id")) for r in match_player_rows if r.get("match_id")})
    club_ids = sorted({str(r.get("club_id")) for r in match_player_rows + member_rows if r.get("club_id")})
    matches_by_id = {}
    clubs_by_id = {}

    if match_ids:
        for chunk in _supabase_chunks(match_ids, 250):
            try:
                resp = (
                    sb.table("matches")
                    .select("match_id,club_id,opponent,score,goals_for,goals_against,result,match_type,match_timestamp,match_date,mom,mom_rating,data")
                    .in_("match_id", chunk)
                    .execute()
                )
                for m in getattr(resp, "data", None) or []:
                    if isinstance(m, dict):
                        matches_by_id[str(m.get("match_id"))] = m
                        if m.get("club_id"):
                            club_ids.append(str(m.get("club_id")))
            except Exception as e:
                print(f"[MERCADO] Erro ao buscar matches: {type(e).__name__}: {e}")

    club_ids = sorted(set(club_ids))
    if club_ids:
        for chunk in _supabase_chunks(club_ids, 250):
            try:
                resp = sb.table("clubs").select("club_id,name,platform,data").in_("club_id", chunk).execute()
                for c in getattr(resp, "data", None) or []:
                    if not isinstance(c, dict):
                        continue
                    data = c.get("data") if isinstance(c.get("data"), dict) else {}
                    club_data = data.get("club") if isinstance(data, dict) else {}
                    clubs_by_id[str(c.get("club_id"))] = c.get("name") or club_data.get("name") or str(c.get("club_id"))
            except Exception as e:
                print(f"[MERCADO] Erro ao buscar clubs: {type(e).__name__}: {e}")

    grouped = {}
    for r in member_rows:
        club_id = str(r.get("club_id") or "sem-clube")
        row = grouped.setdefault(club_id, _market_empty_club(club_id, clubs_by_id.get(club_id) or club_id))
        row["player_name"] = r.get("name") or row.get("player_name") or q
        row["position"] = r.get("position") or row.get("position") or "-"
        row["member_games"] = max(row.get("member_games") or 0, _safe_int(r.get("games")))
        row["member_totals"] = r.get("data") if isinstance(r.get("data"), dict) else r
        if not row.get("games"):
            row["goals"] = max(_safe_int(row.get("goals")), _safe_int(r.get("goals")))
            row["assists"] = max(_safe_int(row.get("assists")), _safe_int(r.get("assists")))
            row["shots"] = max(_safe_int(row.get("shots")), _safe_int(r.get("shots")))
            row["passes_made"] = max(_safe_int(row.get("passes_made")), _safe_int(r.get("passes_made")))
            row["tackles_made"] = max(_safe_int(row.get("tackles_made")), _safe_int(r.get("tackles_made")))
            row["moms"] = max(_safe_int(row.get("moms")), _safe_int(r.get("mom")))
        if r.get("rating") is not None and not row.get("rating_count"):
            row["rating_sum"] += _safe_float(r.get("rating"))
            row["rating_count"] += 1
        if r.get("pass_pct") is not None and not row.get("pass_pct_count"):
            row["pass_pct_sum"] += _safe_float(r.get("pass_pct"))
            row["pass_pct_count"] += 1
        if r.get("tackle_pct") is not None and not row.get("tackle_pct_count"):
            row["tackle_pct_sum"] += _safe_float(r.get("tackle_pct"))
            row["tackle_pct_count"] += 1

    for r in match_player_rows:
        club_id = str(r.get("club_id") or "sem-clube")
        m = matches_by_id.get(str(r.get("match_id"))) or {}
        club_name = clubs_by_id.get(club_id) or club_id
        row = grouped.setdefault(club_id, _market_empty_club(club_id, club_name))
        row["club_name"] = clubs_by_id.get(club_id) or row.get("club_name") or club_id
        row["player_name"] = r.get("player_name") or row.get("player_name") or q
        row["position"] = r.get("position") or row.get("position") or "-"
        row["games"] += 1
        result = m.get("result")
        if result == "V":
            row["wins"] += 1
        elif result == "E":
            row["draws"] += 1
        elif result == "D":
            row["losses"] += 1
        ts = _safe_int(m.get("match_timestamp") or (m.get("data") or {}).get("timestamp"))
        row["last_timestamp"] = max(_safe_int(row.get("last_timestamp")), ts)
        for key in ("goals", "assists", "shots", "passes_made", "tackles_made", "saves", "clean_sheet", "red"):
            target = "clean_sheets" if key == "clean_sheet" else "reds" if key == "red" else key
            row[target] += _safe_int(r.get(key))
        row["moms"] += 1 if _safe_int(r.get("mom")) else 0
        if r.get("rating") is not None:
            row["rating_sum"] += _safe_float(r.get("rating"))
            row["rating_count"] += 1
        if r.get("sofi_rating") is not None:
            row["sofi_sum"] += _safe_float(r.get("sofi_rating"))
            row["sofi_count"] += 1
        if r.get("pass_pct") is not None:
            row["pass_pct_sum"] += _safe_float(r.get("pass_pct"))
            row["pass_pct_count"] += 1
        if r.get("tackle_pct") is not None:
            row["tackle_pct_sum"] += _safe_float(r.get("tackle_pct"))
            row["tackle_pct_count"] += 1
        row["history"].append({
            "match_id": r.get("match_id"),
            "timestamp": ts,
            "date": format_match_date_br(ts) if ts else m.get("match_date"),
            "time": format_match_time_br(ts) if ts else "",
            "opponent": m.get("opponent"),
            "score": m.get("score"),
            "result": m.get("result"),
            "match_type": m.get("match_type"),
            "position": r.get("position"),
            "rating": _safe_float(r.get("rating")),
            "sofi_rating": _safe_float(r.get("sofi_rating")),
            "goals": _safe_int(r.get("goals")),
            "assists": _safe_int(r.get("assists")),
            "shots": _safe_int(r.get("shots")),
            "pass_pct": _safe_float(r.get("pass_pct")),
            "tackle_pct": _safe_float(r.get("tackle_pct")),
        })

    if not grouped:
        cache = load_cache()
        fallback = build_market_analysis_from_cache(q, cache)
        if fallback.get("clubs"):
            return fallback
        if club_name:
            return build_market_analysis_live_ea(q, club_name, platform)
        raise HTTPException(404, f"Jogador '{player_name}' nao encontrado no banco")
    return _market_finalize(grouped, q, "supabase")


def generate_player_scout_report_offline(analytics):
    p = analytics["player"]
    avg = analytics["averages"]
    adv = analytics["advanced"]
    totals = analytics["totals"]
    trend = analytics["trend"]["status"]
    profile = _position_profile(p.get("position"))
    strengths = []
    weaknesses = []
    if avg["rating"] >= 7.5:
        strengths.append(f"Nota media alta ({avg['rating']}) e presenca confiavel.")
    if adv["regularity"] >= 70:
        strengths.append(f"Regularidade forte: {adv['regularity']}% dos jogos com rating >= 7.")
    if totals["goals"] or totals["assists"]:
        strengths.append(f"Impacto ofensivo direto: {totals['goals']} gols e {totals['assists']} assistencias.")
    if avg["passes_pct"] >= 75:
        strengths.append(f"Boa seguranca na circulacao: {avg['passes_pct']}% de passes.")
    if totals["tackles"] or totals["saves"] or totals["clean_sheets"]:
        strengths.append("Contribuicao defensiva relevante para o perfil da posicao.")
    if adv["risk"] > 10:
        weaknesses.append("Risco competitivo acima do ideal por cartoes ou notas baixas.")
    if adv["consistency"] < 65:
        weaknesses.append("Oscilacao de notas acima do desejado; precisa estabilizar desempenho.")
    if avg["passes_pct"] and avg["passes_pct"] < 65:
        weaknesses.append("Eficiencia de passe pode limitar a construcao.")
    if not strengths:
        strengths.append("Boa base estatistica, mas ainda sem destaque dominante no recorte disponivel.")
    if not weaknesses:
        weaknesses.append("Sem alerta grave; foco principal e manter constancia e tomada de decisao.")
    tactical = {
        "GK": "Goleiro de reacao, priorizando seguranca, reposicao curta e protecao de clean sheet.",
        "DEF": "Defensor de cobertura, com foco em antecipacao, linha compacta e saida simples.",
        "MID": "Meio-campista de conexao, ideal para dar ritmo, apoiar pressao e criar superioridade pelo passe.",
        "FWD": "Atacante de decisao, procurando volume de finalizacoes e participacao direta no ultimo terco.",
    }.get(profile, "Jogador de apoio tatico, util para equilibrar posse, pressao e transicao.")
    return f"""## Perfil do jogador
{p['name']} atua como {p.get('position', '-')}, com nota analitica final de **{adv['analytic_score']}/100** e media EA de **{avg['rating']}** nas partidas com historico.

## Pontos fortes
{chr(10).join(f'- {x}' for x in strengths)}

## Pontos fracos
{chr(10).join(f'- {x}' for x in weaknesses)}

## Tendencia recente
O momento recente esta **{trend}** (variacao sofi: {analytics['trend']['delta_recent_sofi']}).

## Funcao tatica ideal
{tactical}

## Comparacao com elenco
Ranking por nota: **{analytics['ranking']['rating_rank_label']}**. Diferenca para media do elenco: **{analytics['team_comparison']['player_vs_team_rating']}** pontos de rating.

## Recomendacao pratica
Priorize treinos e chamadas que maximizem os pontos fortes acima. Em jogos grandes, use o jogador em funcoes que reduzam risco e aumentem participacao nas zonas fortes do mapa estimado.
"""

@app.post("/api/ai/player")
async def ai_player(player_name: str, match_type: str = Query("todos"), period: str = Query("todos"), match_status: str = Query("todas")):
    """Analise de jogador por IA usando o pacote analitico completo."""
    cache = load_cache()
    if not cache or not cache.get("players"):
        raise HTTPException(404, "Sincronize um clube primeiro")

    analytics = build_player_analytics(player_name, cache, match_type, period, match_status)
    player = analytics["player"]

    if not OPENAI_API_KEY:
        analysis = generate_player_scout_report_offline(analytics)
    else:
        try:
            from openai import OpenAI
            client = OpenAI(api_key=OPENAI_API_KEY)
            prompt = f"""Analise o jogador de futebol abaixo do EA FC Pro Clubs e gere um relatorio scout profissional em portugues.

Dados analiticos JSON:
{json.dumps(analytics, ensure_ascii=False, indent=2, default=str)}

Responda em markdown com:
## Perfil do jogador
## Pontos fortes
## Pontos fracos
## Tendencia recente
## Funcao tatica ideal
## Comparacao com elenco
## Recomendacao pratica
"""
            resp = client.chat.completions.create(
                model=OPENAI_MODEL,
                messages=[{"role": "user", "content": prompt}],
                temperature=0.7,
            )
            analysis = resp.choices[0].message.content
        except Exception as e:
            print(f"[AI] Falha ao gerar analise OpenAI para {player_name}: {e}")
            analysis = generate_player_scout_report_offline(analytics)

    return {"player": player, "analytics": analytics, "analysis": analysis}


def _comparison_snapshot(analytics: dict) -> dict:
    """Reduz o pacote analitico ao que realmente ajuda a comparar dois jogadores."""
    p = analytics.get("player") or {}
    avg = analytics.get("averages") or {}
    totals = analytics.get("totals") or {}
    adv = analytics.get("advanced") or {}
    history = analytics.get("history") or []
    games = _safe_int(analytics.get("detail_games") or analytics.get("games_with_history") or p.get("games"))
    goals = _safe_int(totals.get("goals"))
    assists = _safe_int(totals.get("assists"))
    shots = _safe_int(totals.get("shots"))
    wins = sum(1 for h in history if h.get("result") == "V")
    draws = sum(1 for h in history if h.get("result") == "E")
    gk_games = sum(1 for h in history if _position_profile(h.get("position")) == "GK")
    return {
        "nome": p.get("name"),
        "posicao": p.get("position"),
        "jogos": games,
        "nota_ea": _safe_float(avg.get("rating")),
        "nota_sofi": _safe_float(avg.get("sofi_rating")),
        "gols_por_jogo": round(goals / max(games, 1), 2),
        "assistencias_por_jogo": round(assists / max(games, 1), 2),
        "participacoes_por_jogo": round((goals + assists) / max(games, 1), 2),
        "conversao_chutes_pct": round((goals / shots) * 100, 1) if shots else None,
        "passes_pct": avg.get("passes_pct"),
        "desarmes_por_jogo": avg.get("tackles_per_game"),
        "defesas_por_jogo_gk": round(_safe_int(totals.get("saves")) / gk_games, 2) if gk_games else None,
        "mom_por_jogo": round(_safe_int(totals.get("moms")) / max(games, 1), 2),
        "vitorias_pct": round((wins / max(games, 1)) * 100, 1),
        "invencibilidade_pct": round(((wins + draws) / max(games, 1)) * 100, 1),
        "pontos_por_jogo": round((wins * 3 + draws) / max(games, 1), 2),
        "regularidade_nota_7_pct": adv.get("regularity"),
        "consistencia": adv.get("consistency"),
        "score_analitico": adv.get("analytic_score"),
        "tendencia": (analytics.get("trend") or {}).get("status"),
        **_position_snapshot(history),
    }


def _family_metrics(rows: list) -> dict:
    """Metricas de um conjunto de atuacoes (todas na mesma familia de posicao)."""
    n = len(rows)
    if not n:
        return {}
    sm = lambda k: sum(_safe_int(r.get(k)) for r in rows)
    goals, assists, shots = sm("goals"), sm("assists"), sm("shots")
    saves, tackles, passes, reds, moms = sm("saves"), sm("tackles_made"), sm("passes_made"), sm("red"), sum(1 for r in rows if r.get("mom"))
    conceded = [(_safe_int(r.get("goals_conceded")) if r.get("goals_conceded") is not None else _safe_int(r.get("team_goals_against"))) for r in rows]
    gc = sum(conceded)
    wins = sum(1 for r in rows if r.get("result") == "V")
    draws = sum(1 for r in rows if r.get("result") == "E")
    ratings = [_safe_float(r.get("rating")) for r in rows]
    pass_pcts = [_safe_float(r.get("pass_pct")) for r in rows if _safe_float(r.get("pass_pct")) > 0]
    tackle_pcts = [_safe_float(r.get("tackle_pct")) for r in rows if _safe_float(r.get("tackle_pct")) > 0]
    return {
        "nota_ea": round(sum(ratings) / n, 2),
        "gols_por_jogo": round(goals / n, 2),
        "assistencias_por_jogo": round(assists / n, 2),
        "participacoes_por_jogo": round((goals + assists) / n, 2),
        "chutes_por_jogo": round(shots / n, 2),
        "conversao_pct": round(goals / shots * 100, 1) if shots else None,
        "passes_por_jogo": round(passes / n, 2),
        "passes_pct": round(sum(pass_pcts) / len(pass_pcts), 1) if pass_pcts else None,
        "desarmes_por_jogo": round(tackles / n, 2),
        "desarmes_pct": round(sum(tackle_pcts) / len(tackle_pcts), 1) if tackle_pcts else None,
        "defesas_por_jogo": round(saves / n, 2),
        "gols_sofridos_por_jogo": round(gc / n, 2),
        "sem_sofrer_gol_pct": round(sum(1 for c in conceded if c == 0) / n * 100, 1),
        "pct_defesas": round(saves / (saves + gc) * 100, 1) if (saves + gc) else None,
        "jogos_3_ou_mais_sofridos_pct": round(sum(1 for c in conceded if c >= 3) / n * 100, 1),
        "vermelhos_por_jogo": round(reds / n, 2),
        "mom_por_jogo": round(moms / n, 2),
        "vitorias_pct": round(wins / n * 100, 1),
        "pontos_por_jogo": round((wins * 3 + draws) / n, 2),
        "regularidade_nota_7_pct": round(sum(1 for r in ratings if r >= 7) / n * 100, 1),
    }


def _position_snapshot(history: list) -> dict:
    """Descobre a posicao principal do jogador no recorte e calcula as metricas so com os jogos nela."""
    history = history or []
    if not history:
        return {"perfil": None}
    counts = {}
    for h in history:
        fam = _position_profile(h.get("position"))
        counts[fam] = counts.get(fam, 0) + 1
    fam = max(counts, key=lambda k: counts[k])
    rows = [h for h in history if _position_profile(h.get("position")) == fam]
    return {
        "perfil": fam,
        "jogos_na_posicao": len(rows),
        "jogos_fora_da_posicao": len(history) - len(rows),
        "jogos_por_posicao": counts,
        "metricas_posicao": _family_metrics(rows),
    }


# (chave, rotulo, menor_e_melhor, peso) - o que define um bom jogador em cada posicao
_POSITION_METRICS = {
    "GK": (
        ("gols_sofridos_por_jogo", "gols sofridos por jogo", True, 3),
        ("sem_sofrer_gol_pct", "jogos sem sofrer gol %", False, 3),
        ("pct_defesas", "% de defesas", False, 2),
        ("nota_ea", "nota EA", False, 2),
        ("defesas_por_jogo", "defesas por jogo", False, 1),
        ("jogos_3_ou_mais_sofridos_pct", "jogos levando 3+ gols %", True, 1),
        ("pontos_por_jogo", "pontos por jogo", False, 1),
        ("regularidade_nota_7_pct", "regularidade (nota 7+) %", False, 1),
    ),
    "DEF": (
        ("nota_ea", "nota EA", False, 3),
        ("desarmes_por_jogo", "desarmes por jogo", False, 2),
        ("desarmes_pct", "acerto de desarmes %", False, 2),
        ("sem_sofrer_gol_pct", "jogos sem sofrer gol %", False, 2),
        ("gols_sofridos_por_jogo", "gols sofridos pelo time por jogo", True, 2),
        ("passes_pct", "acerto de passes %", False, 1),
        ("vermelhos_por_jogo", "vermelhos por jogo", True, 1),
        ("pontos_por_jogo", "pontos por jogo", False, 1),
        ("participacoes_por_jogo", "gols + assistencias por jogo", False, 1),
    ),
    "MID": (
        ("nota_ea", "nota EA", False, 3),
        ("participacoes_por_jogo", "gols + assistencias por jogo", False, 2),
        ("assistencias_por_jogo", "assistencias por jogo", False, 2),
        ("passes_pct", "acerto de passes %", False, 2),
        ("passes_por_jogo", "passes por jogo", False, 1),
        ("desarmes_por_jogo", "desarmes por jogo", False, 1),
        ("pontos_por_jogo", "pontos por jogo", False, 1),
        ("regularidade_nota_7_pct", "regularidade (nota 7+) %", False, 1),
        ("mom_por_jogo", "MOM por jogo", False, 1),
    ),
    "FWD": (
        ("gols_por_jogo", "gols por jogo", False, 3),
        ("participacoes_por_jogo", "gols + assistencias por jogo", False, 2),
        ("conversao_pct", "conversao de chutes %", False, 2),
        ("nota_ea", "nota EA", False, 2),
        ("assistencias_por_jogo", "assistencias por jogo", False, 1),
        ("chutes_por_jogo", "chutes por jogo", False, 1),
        ("mom_por_jogo", "MOM por jogo", False, 1),
        ("pontos_por_jogo", "pontos por jogo", False, 1),
        ("regularidade_nota_7_pct", "regularidade (nota 7+) %", False, 1),
    ),
}

_POSITION_NAMES = {"GK": ("goleiros", "no gol"), "DEF": ("defensores", "na defesa"), "MID": ("meio-campistas", "no meio"), "FWD": ("atacantes", "no ataque")}
_POSITION_INTRO = {
    "GK": "Participacoes ofensivas, passes e desarmes nao entram, porque nao medem o trabalho do goleiro. Gols sofridos tambem dependem da defesa, por isso o % de defesas pesa junto.",
    "DEF": "O foco e defender: desarmes, acerto de desarme, jogos sem sofrer gol e gols sofridos pelo time com ele em campo. Producao ofensiva conta pouco.",
    "MID": "O foco e construir: participacao em gols, assistencias, acerto e volume de passe, com um peso menor para desarmes.",
    "FWD": "O foco e decidir: gols, participacoes, conversao de chutes e nota. Passes e desarmes nao entram.",
}


def _comparison_offline_position(a: dict, b: dict, fam: str) -> str:
    ma, mb = a.get("metricas_posicao") or {}, b.get("metricas_posicao") or {}
    plural, onde = _POSITION_NAMES.get(fam, ("jogadores", "na posicao"))
    pts = {"a": 0, "b": 0}
    deciding = {"a": [], "b": []}
    lines = []
    for key, label, lower, weight in _POSITION_METRICS[fam]:
        label_cap = label[:1].upper() + label[1:]
        va, vb = ma.get(key), mb.get(key)
        if va is None or vb is None:
            lines.append(f"- {label_cap}: N/D")
            continue
        if va == vb:
            lines.append(f"- {label_cap}: equilibrio ({va})")
            continue
        a_better = (va < vb) if lower else (va > vb)
        side = "a" if a_better else "b"
        pts[side] += weight
        best = a if a_better else b
        deciding[side].append(f"{label} ({va if a_better else vb} contra {vb if a_better else va})")
        lines.append(f"- {label_cap}: **{best.get('nome')}** ({a.get('nome')} {va} x {vb} {b.get('nome')})")
    if pts["a"] == pts["b"]:
        winner_side = "a" if _safe_float(ma.get("nota_ea")) >= _safe_float(mb.get("nota_ea")) else "b"
    else:
        winner_side = "a" if pts["a"] > pts["b"] else "b"
    winner, runner = (a, b) if winner_side == "a" else (b, a)
    gap = abs(pts["a"] - pts["b"])
    min_games = min(_safe_int(a.get("jogos_na_posicao")), _safe_int(b.get("jogos_na_posicao")))
    confidence = "alta" if gap >= 6 and min_games >= 8 else "media" if gap >= 3 and min_games >= 4 else "baixa"
    amostra = f"\n\nAtencao: amostra pequena ({a.get('jogos_na_posicao')} x {b.get('jogos_na_posicao')} jogos {onde})." if min_games < 5 else ""

    def bloco(p):
        m = p.get("metricas_posicao") or {}
        fora = _safe_int(p.get("jogos_fora_da_posicao"))
        linha = f" Jogou tambem {fora} jogo(s) em outra posicao, que ficaram fora desta leitura." if fora else ""
        itens = []
        for key, label, _lower, _w in _POSITION_METRICS[fam]:
            v = m.get(key)
            itens.append(f"{label}: **{'N/D' if v is None else v}**")
        return f"- {p.get('jogos_na_posicao')} jogos {onde}.{linha}\n- " + "; ".join(itens) + "."

    reasons = ", ".join(deciding[winner_side][:3]) or "desempate pela nota EA"
    melhorar = deciding[winner_side][0] if deciding[winner_side] else "esses pontos"
    return f"""## Resumo executivo
Comparativo de {plural}: **{a.get('nome')}** x **{b.get('nome')}**, usando somente os jogos em que cada um atuou {onde}. {_POSITION_INTRO.get(fam, '')}

## {a.get('nome')}
{bloco(a)}

## {b.get('nome')}
{bloco(b)}

## Leitura por indicador
{chr(10).join(lines)}

## Veredito: {winner.get('nome')}
**{winner.get('nome')} vence a comparacao de {plural}**, com confianca **{confidence}**. Pesaram mais: {reasons}.{amostra}

## Conclusao
Diferenca de pontos ponderados: {max(pts.values())} x {min(pts.values())}. **{runner.get('nome')}** reduz a distancia principalmente melhorando {melhorar}.
"""


def _comparison_offline(a: dict, b: dict) -> str:
    if a.get("perfil") and a.get("perfil") == b.get("perfil") and a.get("perfil") in _POSITION_METRICS:
        return _comparison_offline_position(a, b, a.get("perfil"))
    nomes_pos = {"GK": "goleiro", "DEF": "defensor", "MID": "meio-campista", "FWD": "atacante"}
    aviso_pos = ""
    if a.get("perfil") and b.get("perfil") and a.get("perfil") != b.get("perfil"):
        aviso_pos = (f"\n\n> Atencao: jogam em posicoes diferentes ({a.get('nome')} como {nomes_pos.get(a.get('perfil'), a.get('perfil'))}, "
                     f"{b.get('nome')} como {nomes_pos.get(b.get('perfil'), b.get('perfil'))}). Para uma leitura justa, use o filtro de posicao do Comparar.")
    def leader(metric, lower=False):
        va, vb = a.get(metric), b.get(metric)
        if va is None or vb is None or va == vb:
            return "equilibrio"
        better = a if ((va < vb) if lower else (va > vb)) else b
        return str(better.get("nome") or "-")

    score_a = _safe_float(a.get("score_analitico"))
    score_b = _safe_float(b.get("score_analitico"))
    if score_a == score_b:
        score_a = _safe_float(a.get("nota_ea"))
        score_b = _safe_float(b.get("nota_ea"))
    winner, runner_up = (a, b) if score_a >= score_b else (b, a)
    deciding = []
    for key, label in (
        ("nota_ea", "nota EA"), ("participacoes_por_jogo", "participacoes por jogo"),
        ("pontos_por_jogo", "pontos por jogo"), ("regularidade_nota_7_pct", "regularidade"),
        ("passes_pct", "eficiencia de passe"), ("desarmes_por_jogo", "desarmes por jogo"),
    ):
        if _safe_float(winner.get(key)) > _safe_float(runner_up.get(key)):
            deciding.append(f"{label} ({winner.get(key)} contra {runner_up.get(key)})")
    reasons = ", ".join(deciding[:3]) or "vantagem no score analitico geral"
    gap = abs(_safe_float(winner.get("score_analitico")) - _safe_float(runner_up.get("score_analitico")))
    confidence = "alta" if gap >= 8 else "media" if gap >= 3 else "baixa"

    return f"""## Resumo executivo
Comparativo de **{a.get('nome')}** ({a.get('posicao')}) e **{b.get('nome')}** ({b.get('posicao')}) no mesmo recorte de partidas. A leitura considera funcoes diferentes e evita comparar metricas sem dado.{aviso_pos}

## Vantagens de {a.get('nome')}
- Nota EA: **{a.get('nota_ea')}**; participacoes por jogo: **{a.get('participacoes_por_jogo')}**.
- Passes certos: **{a.get('passes_pct')}%**; desarmes por jogo: **{a.get('desarmes_por_jogo')}**.
- Vitorias com ele: **{a.get('vitorias_pct')}%**; pontos por jogo: **{a.get('pontos_por_jogo')}**.

## Vantagens de {b.get('nome')}
- Nota EA: **{b.get('nota_ea')}**; participacoes por jogo: **{b.get('participacoes_por_jogo')}**.
- Passes certos: **{b.get('passes_pct')}%**; desarmes por jogo: **{b.get('desarmes_por_jogo')}**.
- Vitorias com ele: **{b.get('vitorias_pct')}%**; pontos por jogo: **{b.get('pontos_por_jogo')}**.

## Leitura por indicador
- Maior impacto ofensivo: **{leader('participacoes_por_jogo')}**.
- Melhor aproveitamento coletivo: **{leader('pontos_por_jogo')}**.
- Maior regularidade: **{leader('regularidade_nota_7_pct')}**.
- Melhor eficiencia de passe: **{leader('passes_pct')}**.
- Maior volume defensivo por jogo: **{leader('desarmes_por_jogo')}**.

## Veredito: {winner.get('nome')}
**{winner.get('nome')} vence a comparacao**, com confianca **{confidence}**. Os principais fatores foram {reasons}. Score analitico: **{winner.get('score_analitico')}** contra **{runner_up.get('score_analitico')}**.

## Conclusao
No recorte analisado, **{winner.get('nome')}** apresenta o conjunto mais forte. **{runner_up.get('nome')}** ainda pode ser a escolha mais adequada quando a necessidade tatica exigir especificamente suas caracteristicas ou posicao.
"""


@app.get("/api/admin/ea-raw-sample")
def ea_raw_sample(platform: str = Query("common-gen5"), current_user: dict = Depends(require_admin)):
    """Amostra crua da EA (1 partida, 1 membro, stats do clube) para conferir quais campos vieram."""
    club_id = str((current_user or {}).get("club_id") or "").strip()
    if not club_id:
        raise HTTPException(400, "Usuario sem clube")
    def first(x):
        if isinstance(x, list):
            return x[0] if x else None
        if isinstance(x, dict) and isinstance(x.get("members"), list):
            return x["members"][0] if x["members"] else None
        return x
    out = {"club_id": club_id, "platform": platform}
    for label, fn in (
        ("match", lambda: ea_client.matches(club_id, "friendlyMatch", platform, max_count=1) or ea_client.matches(club_id, "leagueMatch", platform, max_count=1)),
        ("member_career", lambda: ea_client._get(f"{ea_client.BASE_URL}/members/career/stats", {"clubId": club_id, "platform": platform})),
        ("member_stats", lambda: ea_client.members_detail(club_id, platform)),
        ("overall", lambda: ea_client._get(f"{ea_client.BASE_URL}/clubs/overallStats", {"clubIds": club_id, "platform": platform})),
        ("seasonal", lambda: ea_client.seasonal_stats(club_id, platform)),
    ):
        try:
            out[label] = first(fn())
        except Exception as e:
            out[label] = {"erro": f"{type(e).__name__}: {e}"}
    return out


@app.post("/api/ai/compare-players")
async def ai_compare_players(
    player_a: str,
    player_b: str,
    match_type: str = Query("todos"),
    period: str = Query("todos"),
    match_status: str = Query("todas"),
    edition: str = Query("todas"),
    position: str = Query("TODAS"),
):
    """Compara dois jogadores no mesmo recorte e gera parecer scout com GPT."""
    if not str(player_a or "").strip() or not str(player_b or "").strip():
        raise HTTPException(400, "Selecione dois jogadores")
    cache = load_cache()
    if not cache or not cache.get("players"):
        raise HTTPException(404, "Sincronize um clube primeiro")
    club_id = str((cache.get("club") or {}).get("id") or "")
    linked = []
    for linked_id in _linked_club_ids(club_id):
        linked.extend(load_matches_supabase(linked_id, limit=5000))
    if linked:
        cache = {**cache, "matches": merge_match_lists_for_storage(club_id, linked, cache.get("matches") or [])}
    analytics_a = build_player_analytics(player_a, cache, match_type, period, match_status, edition, position)
    analytics_b = build_player_analytics(player_b, cache, match_type, period, match_status, edition, position)
    snapshot_a = _comparison_snapshot(analytics_a)
    snapshot_b = _comparison_snapshot(analytics_b)
    analysis = _comparison_offline(snapshot_a, snapshot_b)
    source = "offline"
    if OPENAI_API_KEY:
        try:
            from openai import OpenAI
            client = OpenAI(api_key=OPENAI_API_KEY)
            pos_up = str(position or "TODAS").upper()
            recorte_pos = ("somente jogos atuando como " + pos_up) if pos_up != "TODAS" else "todas as posicoes"
            prompt = f"""Atue como scout profissional de EA FC Pro Clubs. Compare os dois jogadores usando SOMENTE os dados abaixo, que pertencem ao mesmo filtro.

Jogador A: {json.dumps(snapshot_a, ensure_ascii=False, indent=2, default=str)}
Jogador B: {json.dumps(snapshot_b, ensure_ascii=False, indent=2, default=str)}

Regras:
- Nao invente estatisticas e trate null como N/D.
- Considere diferencas de posicao e funcao; nao compare defesas de goleiro com jogador de linha.
- Recorte de posicao: {recorte_pos}.
- Cada jogador tem "perfil" (posicao principal no recorte) e "metricas_posicao" (calculadas SO com os jogos nessa posicao). Se os perfis forem iguais, compare pelas metricas_posicao e pelos criterios da posicao:
  - GK: gols sofridos/J, jogos sem sofrer gol, % de defesas, nota, defesas/J, jogos levando 3+ gols. Ignore participacoes, passes e desarmes.
  - DEF: nota, desarmes/J, acerto de desarme, jogos sem sofrer gol, gols sofridos pelo time/J, passes %, vermelhos. Producao ofensiva pesa pouco.
  - MID: nota, gols+assistencias/J, assistencias/J, passes % e volume, desarmes/J, regularidade.
  - FWD: gols/J, gols+assistencias/J, conversao, nota, chutes/J, MOM/J. Ignore passes e desarmes.
- Se os perfis forem diferentes, deixe claro que jogam em posicoes diferentes e compare o que e comum (nota, pontos, regularidade).
- Priorize metricas por jogo, percentuais, regularidade e impacto nos resultados.
- Explique amostra pequena quando o numero de jogos for muito diferente.
- Escolha obrigatoriamente UM vencedor geral entre os dois, mesmo se atuarem em funcoes diferentes.
- Justifique o vencedor com pelo menos tres numeros do recorte e informe confianca alta, media ou baixa.
- Se as posicoes forem diferentes, explique a ressalva tatica, mas nao deixe de dar o veredito.

Responda em portugues, markdown, com:
## Resumo executivo
## Comparacao indicador por indicador
## Pontos fortes de cada jogador
## Pontos de atencao
## Melhor encaixe por cenario
## Veredito: [nome do vencedor]
## Conclusao scout
"""
            resp = client.chat.completions.create(
                model=OPENAI_MODEL,
                messages=[
                    {"role": "system", "content": "Voce e um scout de futebol objetivo, criterioso e orientado por dados."},
                    {"role": "user", "content": prompt},
                ],
                temperature=0.35,
            )
            analysis = resp.choices[0].message.content or analysis
            source = "openai"
        except Exception as e:
            print(f"[AI] Falha ao comparar {player_a} e {player_b}: {e}")
    return {"player_a": snapshot_a, "player_b": snapshot_b, "analysis": analysis, "source": source}

def generate_player_analysis_offline(p):
    """Análise offline baseada em estat&iacute;sticas"""
    rating = p['rating']
    
    if rating >= 8: nivel = "EXCELENTE ⭐⭐⭐⭐⭐"
    elif rating >= 7.5: nivel = "MUITO BOM ⭐⭐⭐⭐"
    elif rating >= 7: nivel = "BOM ⭐⭐⭐"
    elif rating >= 6.5: nivel = "REGULAR ⭐⭐"
    else: nivel = "PRECISA MELHORAR ⭐"
    
    pontos_fortes = []
    pontos_fracos = []
    
    if p['pass_pct'] >= 75: pontos_fortes.append(f"Excelente precisão de passes ({p['pass_pct']}%)")
    elif p['pass_pct'] < 60: pontos_fracos.append(f"Precisão de passes baixa ({p['pass_pct']}%)")
    
    if p['tackle_pct'] >= 50: pontos_fortes.append(f"Bom em divididas ({p['tackle_pct']}%)")
    elif p['tackle_pct'] < 30: pontos_fracos.append(f"Divididas precisam melhorar ({p['tackle_pct']}%)")
    
    if p['goals_per_game'] >= 0.5: pontos_fortes.append(f"Artilheiro ({p['goals_per_game']} gols/jogo)")
    if p['mom'] >= 3: pontos_fortes.append(f"Decisivo: {p['mom']} MOMs")
    
    if not pontos_fortes: pontos_fortes.append("Atuação consistente")
    if not pontos_fracos: pontos_fracos.append("Continue evoluindo")
    
    return f"""## 📊 Análise: {p['name']}

**Posição:** {p['position']} | **Jogos:** {p['games']} | **Nível:** {nivel}

## ✅ Pontos Fortes
{chr(10).join(f'- {pf}' for pf in pontos_fortes)}

## ⚠️ Pontos a Melhorar
{chr(10).join(f'- {pf}' for pf in pontos_fracos)}

## 🎯 Recomendação Tática
{'Mantenha a regularidade. Jogador essencial para o time.' if rating >= 7.5 else 'Trabalhe consistência e participação ofensiva.'}

## 🏆 Nota Geral
**{rating}/10**
"""


@app.get("/api/ai/team")
async def ai_team(formation: str = Query("3-5-2")):
    """Análise do time ideal"""
    cache = load_cache()
    if not cache or not cache.get("players"):
        raise HTTPException(404, "Sincronize um clube primeiro")
    
    players = apply_player_profiles_to_players(cache.get("players", []), (cache.get("club") or {}).get("id"))
    ideal = build_ideal_team(players, formation)
    
    text = f"""## 🏆 Time Ideal — Formação {ideal['formation']}

### Escalação
"""
    for p in ideal["players"]:
        text += f"- **{p['field_pos']}** — {p['name']} (Nota: {p['rating']})\n"
    
    text += f"""
### 📋 Análise Tática

A formação **{ideal['formation']}** foi escolhida com base no elenco disponível, priorizando os jogadores com melhor desempenho em cada posição.

### 🎯 Pontos Fortes
- Equilíbrio entre defesa e ataque
- Aproveitamento dos jogadores em melhor fase
- Distribuição tática otimizada

### ⚡ Recomendações
- Manter intensidade no meio-campo
- Aproveitar laterais para ataques rápidos
- Pressão alta na recuperação de bola
"""
    return {"team": ideal, "analysis": text}


# ============================================================
# JOGADOR - DETALHES E HISTORICO
# ============================================================

@app.get("/api/player/{player_name}/analytics")
def get_player_analytics(player_name: str, match_type: str = Query("todos"), period: str = Query("todos"), match_status: str = Query("todas")):
    """Retorna analytics profissional completo do jogador."""
    cache = load_cache()
    return build_player_analytics(player_name, cache, match_type, period, match_status)


@app.get("/api/market/player/{player_name}")
def get_market_player_analysis(
    player_name: str,
    club_name: str = Query("", description="Clube atual do jogador para busca ao vivo na EA quando nao existir no banco"),
    platform: str = Query("auto"),
    current_user: dict = Depends(get_current_user),
):
    """Analise de mercado: carreira do jogador por clube salvo no banco."""
    return build_market_analysis_supabase(player_name, club_name, platform)


@app.get("/api/player/{player_name}")
def get_player_detail(player_name: str, current_user: dict = Depends(get_current_user)):
    """Retorna jogador + ultimas 100 partidas dele com nota sofisticada"""
    cache = load_cache()
    if not cache or not cache.get("players"):
        raise HTTPException(404, "Sincronize um clube primeiro")

    pname = player_name.strip().lower()
    player = next((p for p in cache["players"] if p["name"].lower() == pname), None)
    if not player:
        raise HTTPException(404, f"Jogador '{player_name}' nao encontrado")

    # Coleta histórico em todas as partidas
    history = []
    for m in cache.get("matches", []):
        for pr in (m.get("players_ratings") or []):
            if pr["name"].lower() == pname:
                history.append({
                    "match_id": m.get("match_id"),
                    "opponent": m.get("opponent"),
                    "date": (format_match_date_br(m.get("timestamp")) if m.get("timestamp") else m.get("date")),
                    "timestamp": m.get("timestamp"),
                    "score": m.get("score"),
                    "result": m.get("result"),
                    "match_type": m.get("match_type", "liga"),
                    "position": pr.get("pos"),
                    "rating": pr.get("rating"),
                    "sofi_rating": pr.get("sofi_rating", pr.get("rating")),
                    "goals": pr.get("goals", 0),
                    "assists": pr.get("assists", 0),
                    "shots": pr.get("shots", 0),
                    "pass_pct": pr.get("pass_pct", 0),
                    "tackle_pct": pr.get("tackle_pct", 0),
                    "saves": pr.get("saves", 0),
                    "mom": pr.get("mom", 0),
                })
                break

    # Ordena por data desc e pega 100
    history.sort(key=lambda x: x.get("timestamp", 0), reverse=True)
    # Sem corte: usa todas as partidas salvas do jogador no clube/filtro

    # Estatisticas agregadas do historico
    h_stats = {"games": len(history), "goals": 0, "assists": 0, "avg_rating": 0, "avg_sofi": 0, "moms": 0}
    if history:
        h_stats["goals"] = sum(h["goals"] for h in history)
        h_stats["assists"] = sum(h["assists"] for h in history)
        h_stats["avg_rating"] = round(sum(float(h["rating"]) for h in history) / len(history), 2)
        h_stats["avg_sofi"] = round(sum(float(h["sofi_rating"]) for h in history) / len(history), 2)
        h_stats["moms"] = sum(1 for h in history if h.get("mom"))

    return {"player": player, "history": history, "history_stats": h_stats}


# ============================================================
# CADASTRO DE JOGADORES - AJUSTES MANUAIS
# ============================================================

class PlayerProfileUpdate(BaseModel):
    manual_position: Optional[str] = None
    archetype: Optional[str] = None
    playstyles: Optional[List[str]] = None
    notes: Optional[str] = None
    ignored: Optional[bool] = None
    availability_today: Optional[bool] = None
    availability_date: Optional[str] = None


def _current_club_id_from_cache() -> str:
    cache = load_cache() or {}
    club = cache.get("club") or {}
    return str(club.get("id") or "default")


def load_player_profiles(club_id: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    club_id = str(club_id or _current_club_id_from_cache())
    profiles_sb = load_player_profiles_supabase(club_id)
    if profiles_sb:
        return profiles_sb
    try:
        conn = sqlite3.connect(DB_FILE)
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT player_name, manual_position, archetype, playstyles, notes FROM player_profiles WHERE club_id=?",
            (club_id,),
        ).fetchall()
        conn.close()
        profiles = {}
        for r in rows:
            clean_notes, ignored, availability_today, availability_date = unpack_player_profile_notes(r["notes"])
            profiles[r["player_name"]] = {
                "manual_position": r["manual_position"],
                "archetype": r["archetype"],
                "playstyles": json.loads(r["playstyles"] or "[]") if r["playstyles"] else [],
                "notes": clean_notes,
                "ignored": ignored,
                "is_ignored": ignored,
                "availability_today": availability_today,
                "availability_date": availability_date,
            }
        return profiles
    except Exception as e:
        print(f"[profiles] erro ao carregar perfis: {e}")
        return {}


@app.get("/api/player-profiles")
def list_player_profiles(current_user: dict = Depends(get_current_user)):
    """Lista ajustes manuais de posicao/arquetipo do clube sincronizado."""
    club_id = str((current_user or {}).get("club_id") or _current_club_id_from_cache())
    profiles = load_player_profiles(club_id)
    cache = load_cache() or {}
    players = cache.get("players") or []
    return {"club_id": club_id, "profiles": profiles, "players_count": len(players)}


@app.put("/api/player-profiles/{player_name}")
def update_player_profile(player_name: str, item: PlayerProfileUpdate, current_user: dict = Depends(get_current_user)):
    """Salva ajuste manual. Admin edita tudo; jogador edita o proprio scout."""
    club_id = str((current_user or {}).get("club_id") or _current_club_id_from_cache())
    is_admin_user = str((current_user or {}).get("cargo") or "").strip().lower() == "admin"
    def _profile_owner_key(value):
        return _strip_accents(str(value or "").strip().lower()).replace(" ", "")
    current_names = {
        _profile_owner_key((current_user or {}).get("usuario")),
        _profile_owner_key((current_user or {}).get("nome")),
    }
    if not is_admin_user and _profile_owner_key(player_name) not in current_names:
        raise HTTPException(403, "Jogador so pode editar o proprio scout")
    field_set = set(getattr(item, "model_fields_set", None) or getattr(item, "__fields_set__", set()) or set())
    existing = (load_player_profiles(club_id) or {}).get(player_name, {}) or {}

    raw_manual_position = item.manual_position if "manual_position" in field_set else existing.get("manual_position")
    raw_archetype = item.archetype if "archetype" in field_set else existing.get("archetype")
    raw_playstyles = item.playstyles if "playstyles" in field_set else existing.get("playstyles")
    raw_notes = (item.notes if "notes" in field_set else existing.get("notes")) if is_admin_user else existing.get("notes")
    raw_ignored = (item.ignored if "ignored" in field_set else existing.get("ignored")) if is_admin_user else existing.get("ignored")
    raw_availability_today = item.availability_today if "availability_today" in field_set else existing.get("availability_today")
    raw_availability_date = item.availability_date if "availability_date" in field_set else existing.get("availability_date")

    manual_position = (raw_manual_position or "").strip() or None
    archetype = (raw_archetype or "").strip() or None
    playstyles = [str(x).strip() for x in (raw_playstyles or []) if str(x).strip()][:3]
    notes = (raw_notes or "").strip() or None
    ignored = bool(raw_ignored)
    availability_today = bool(raw_availability_today) if raw_availability_today is not None else None
    availability_date = str(raw_availability_date or "").strip()[:10] or None
    stored_notes = pack_player_profile_notes(notes, ignored, availability_today, availability_date)
    try:
        conn = sqlite3.connect(DB_FILE)
        if manual_position or archetype or playstyles or notes or ignored or availability_today is not None or availability_date:
            conn.execute(
                """
                INSERT INTO player_profiles (club_id, player_name, manual_position, archetype, playstyles, notes, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(club_id, player_name) DO UPDATE SET
                    manual_position=excluded.manual_position,
                    archetype=excluded.archetype,
                    playstyles=excluded.playstyles,
                    notes=excluded.notes,
                    updated_at=CURRENT_TIMESTAMP
                """,
                (club_id, player_name, manual_position, archetype, json.dumps(playstyles, ensure_ascii=False), stored_notes),
            )
        else:
            conn.execute(
                "DELETE FROM player_profiles WHERE club_id=? AND player_name=?",
                (club_id, player_name),
            )
        conn.commit()
        conn.close()
        save_player_profile_supabase(
            club_id, player_name, manual_position, archetype, playstyles, notes,
            ignored=ignored, availability_today=availability_today, availability_date=availability_date,
        )
    except Exception as e:
        print(f"[profiles] erro ao salvar perfil de {player_name}: {e}")
        raise HTTPException(500, f"Erro ao salvar perfil: {e}")
    return {
        "club_id": club_id,
        "player_name": player_name,
        "manual_position": manual_position,
        "archetype": archetype,
        "playstyles": playstyles,
        "notes": notes,
        "ignored": ignored,
        "is_ignored": ignored,
        "availability_today": availability_today,
        "availability_date": availability_date,
    }



# ============================================================
# ADVERSARIOS - SCOUT PRE-JOGO
# ============================================================

class OpponentScoutRequest(BaseModel):
    names: List[str]
    platform: str = "auto"


def _num(value, default=0.0):
    try:
        if value is None or value == "":
            return default
        return float(value)
    except Exception:
        return default


def _int_num(value, default=0):
    try:
        if value is None or value == "":
            return default
        return int(float(value))
    except Exception:
        return default


def _light_fetch_opponent_matches(club_id: str, platform: str):
    """Busca leve para scouting de adversario, sem afetar o historico do clube principal."""
    raw = []
    debug = []
    seen = set()
    for mt in ("leagueMatch", "playoffMatch", "friendlyMatch"):
        try:
            data = ea_client.matches(club_id, mt, platform, max_count=20)
            count = len(data) if isinstance(data, list) else 0
            debug.append({"matchType": mt, "count": count, "ok": isinstance(data, list)})
            if isinstance(data, list):
                for item in data:
                    if not isinstance(item, dict):
                        continue
                    key = stable_match_id_for_storage(item, club_id)
                    if key in seen:
                        continue
                    seen.add(key)
                    item["_origin"] = mt
                    raw.append(item)
        except Exception as e:
            debug.append({"matchType": mt, "count": 0, "ok": False, "error": f"{type(e).__name__}: {e}"})
            print(f"[ADVERSARIOS] Erro ao buscar {mt} de {club_id}: {type(e).__name__}: {e}")
    return raw, debug


def _infer_opponent_style(stats: dict, players: list, matches: list):
    gf = _num(stats.get("goals_per_match"), 0)
    ga = round(_num(stats.get("goals_against"), 0) / max(_int_num(stats.get("matches_played"), 0), 1), 2)
    wr = _num(stats.get("win_rate"), 0)
    clean = _int_num(stats.get("clean_sheets"), 0)
    top_goals = sum(_int_num(p.get("goals"), 0) for p in (players or [])[:5])
    top_assists = sum(_int_num(p.get("assists"), 0) for p in (players or [])[:5])
    if gf >= 3.2 and top_goals >= top_assists:
        style = "Ofensivo direto"
    elif top_assists > top_goals and gf >= 2.2:
        style = "Criação e passe"
    elif clean >= max(2, len(matches) // 4) and ga <= 1.5:
        style = "Bloco sólido"
    elif gf >= 2.5 and ga >= 2.5:
        style = "Trocação aberta"
    elif wr >= 60:
        style = "Competitivo equilibrado"
    else:
        style = "Irregular / reativo"
    return style, ga


def _opponent_grade(stats: dict, players: list, goals_against_avg: float):
    wr = _num(stats.get("win_rate"), 0)
    gf = _num(stats.get("goals_per_match"), 0)
    gd = _num(stats.get("goal_diff"), 0) / max(_int_num(stats.get("matches_played"), 0), 1)
    avg_rating = 0
    if players:
        avg_rating = sum(_num(p.get("rating"), 0) for p in players[:8]) / max(len(players[:8]), 1)
    grade = (wr * 0.38) + (min(gf, 5) * 10) + (max(min(gd, 4), -4) * 5) + (avg_rating * 5) - (goals_against_avg * 4)
    grade = max(0, min(100, round(grade, 1)))
    if grade >= 82:
        rank = "S"
    elif grade >= 70:
        rank = "A"
    elif grade >= 58:
        rank = "B"
    elif grade >= 45:
        rank = "C"
    else:
        rank = "D"
    return grade, rank


def _build_opponent_strategy(stats: dict, players: list, style: str, ga_avg: float):
    strengths = []
    weaknesses = []
    strategy = []
    gf = _num(stats.get("goals_per_match"), 0)
    wr = _num(stats.get("win_rate"), 0)
    clean = _int_num(stats.get("clean_sheets"), 0)
    if wr >= 60:
        strengths.append("bom aproveitamento recente")
    if gf >= 3:
        strengths.append("alto volume de gols")
    if clean >= 2:
        strengths.append("consegue jogos sem sofrer gol")
    if players:
        p = players[0]
        strengths.append(f"jogador destaque: {p.get('name')} ({p.get('rating')})")
    if not strengths:
        strengths.append("time ainda sem padrão forte detectado nos dados recentes")
    if ga_avg >= 2.5:
        weaknesses.append("cede muitas chances e sofre muitos gols")
    if gf < 1.5:
        weaknesses.append("baixo poder ofensivo recente")
    if wr < 40:
        weaknesses.append("oscilação de resultados")
    if not weaknesses:
        weaknesses.append("não há fraqueza gritante nos dados recentes")
    if style in ("Ofensivo direto", "Trocação aberta"):
        strategy.append("evitar perder bola no meio e atacar o espaço nas costas")
        strategy.append("baixar a exposição dos zagueiros nos primeiros minutos")
    elif style == "Bloco sólido":
        strategy.append("circular a bola com paciência e buscar inversões rápidas")
        strategy.append("forçar finalizações de média distância e rebotes")
    elif style == "Criação e passe":
        strategy.append("pressionar o armador e cortar linhas de passe por dentro")
        strategy.append("não deixar o meia receber de frente")
    else:
        strategy.append("começar pressionando para testar a saída de bola")
        strategy.append("manter posse e atrair erro antes de acelerar")
    return strengths, weaknesses, "; ".join(strategy) + "."


def build_opponent_scout(club_name: str, platform: str = "auto"):
    name = (club_name or "").strip()
    if not name:
        return {"name": club_name, "found": False, "error": "Nome vazio"}
    try:
        search = ea_client.search_club(name, platform)
        if not search.get("success"):
            print(f"[ADVERSARIOS] Clube nao encontrado: {name}")
            return {"name": name, "found": False, "error": "Clube nao encontrado"}
        club_id = str(search.get("clubId"))
        plat = search.get("platform") or platform or "common-gen5"
        real_name = search.get("name") or name
        overall = ea_client.overall_stats(club_id, plat)
        members = ea_client.members(club_id, plat)
        all_players = parse_players(members)
        players = all_players[:5]
        roster = [
            {
                "name": p.get("name"),
                "position": p.get("position"),
                "games": p.get("games"),
                "rating": p.get("rating"),
                "goals": p.get("goals"),
                "assists": p.get("assists"),
            }
            for p in sorted(all_players, key=lambda x: _int_num(x.get("games"), 0), reverse=True)
        ]
        raw_matches, debug = _light_fetch_opponent_matches(club_id, plat)
        matches = parse_matches(raw_matches, club_id)
        # Quem realmente entrou em campo nas partidas recentes do adversario
        recent = {}
        for mt in matches:
            for pr in mt.get("players_ratings") or []:
                nm = str(pr.get("name") or "").strip()
                if not nm:
                    continue
                key = nm.lower()
                row = recent.setdefault(key, {"name": nm, "apps": 0, "goals": 0, "assists": 0, "rating_sum": 0.0, "positions": {}, "last_ts": 0})
                row["apps"] += 1
                row["goals"] += _int_num(pr.get("goals"), 0)
                row["assists"] += _int_num(pr.get("assists"), 0)
                row["rating_sum"] += _num(pr.get("rating"), 0)
                pos = str(pr.get("pos") or "?")
                row["positions"][pos] = row["positions"].get(pos, 0) + 1
                row["last_ts"] = max(row["last_ts"], _int_num(mt.get("timestamp"), 0))
        recent_players = []
        for row in recent.values():
            recent_players.append({
                "name": row["name"],
                "apps": row["apps"],
                "goals": row["goals"],
                "assists": row["assists"],
                "rating": round(row["rating_sum"] / max(row["apps"], 1), 2),
                "position": max(row["positions"].items(), key=lambda kv: kv[1])[0] if row["positions"] else "?",
                "last_date": format_match_date_br(row["last_ts"]) if row["last_ts"] else None,
            })
        recent_players.sort(key=lambda x: (x["apps"], x["rating"]), reverse=True)
        stats = calc_club_stats(overall, {}, matches)
        if not stats.get("matches_played") and matches:
            stats = calc_club_stats([], {}, matches)
        style, ga_avg = _infer_opponent_style(stats, players, matches)
        grade, rank = _opponent_grade(stats, players, ga_avg)
        strengths, weaknesses, strategy = _build_opponent_strategy(stats, players, style, ga_avg)
        return {
            "name": real_name,
            "searched_name": name,
            "found": True,
            "club_id": club_id,
            "platform": plat,
            "grade": grade,
            "rank": rank,
            "style": style,
            "stats": {
                "matches": _int_num(stats.get("matches_played"), len(matches)),
                "wins": _int_num(stats.get("wins"), 0),
                "draws": _int_num(stats.get("draws"), 0),
                "losses": _int_num(stats.get("losses"), 0),
                "win_rate": _num(stats.get("win_rate"), 0),
                "goals_for": _int_num(stats.get("goals_for"), 0),
                "goals_against": _int_num(stats.get("goals_against"), 0),
                "goal_diff": _int_num(stats.get("goal_diff"), 0),
                "goals_per_match": _num(stats.get("goals_per_match"), 0),
                "goals_against_per_match": ga_avg,
                "clean_sheets": _int_num(stats.get("clean_sheets"), 0),
            },
            "top_players": players,
            "roster": roster,
            "recent_players": recent_players,
            "recent_matches_count": len(matches),
            "strengths": strengths,
            "weaknesses": weaknesses,
            "strategy": strategy,
            "debug": debug,
        }
    except Exception as e:
        print(f"[ADVERSARIOS] Erro ao analisar {name}: {type(e).__name__}: {e}")
        return {"name": name, "found": False, "error": f"{type(e).__name__}: {e}"}


@app.post("/api/opponents/scout")
def scout_opponents(req: OpponentScoutRequest, current_user: dict = Depends(require_admin)):
    names = []
    seen = set()
    for raw in req.names or []:
        nm = (raw or "").strip()
        if not nm:
            continue
        key = nm.lower()
        if key in seen:
            continue
        seen.add(key)
        names.append(nm)
    names = names[:5]
    if not names:
        raise HTTPException(400, "Informe pelo menos um clube adversario")
    results = [build_opponent_scout(nm, req.platform) for nm in names]
    return {"count": len(results), "opponents": results}


# ============================================================
# TROFEUS - CRUD
# ============================================================

class TrophyItem(BaseModel):
    tournament_name: str
    season: Optional[str] = None
    trophy_type: str = "copa"
    final_match_id: Optional[str] = None
    formation: Optional[str] = None
    notes: Optional[str] = None


def _user_club_id(current_user: dict) -> str:
    return str((current_user or {}).get("club_id") or _current_club_id_from_cache() or "").strip()


@app.get("/api/trophies")
def list_trophies(current_user: dict = Depends(get_current_user)):
    club_id = _user_club_id(current_user)
    if not club_id:
        return []
    sb = get_supabase()
    if not sb:
        return []
    try:
        resp = (
            sb.table("trophies")
            .select("*")
            .eq("club_id", club_id)
            .order("created_at", desc=True)
            .execute()
        )
        return getattr(resp, "data", None) or []
    except Exception as e:
        print(f"[SUPABASE] Aviso ao listar trofeus: {type(e).__name__}: {e}")
        return []


@app.post("/api/trophies")
def create_trophy(item: TrophyItem, current_user: dict = Depends(require_admin)):
    club_id = _user_club_id(current_user)
    if not club_id:
        raise HTTPException(400, "Clube nao identificado")
    name = (item.tournament_name or "").strip()
    if not name:
        raise HTTPException(400, "Nome do torneio obrigatorio")
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    payload = {
        "club_id": club_id,
        "tournament_name": name,
        "season": (item.season or "").strip() or None,
        "trophy_type": (item.trophy_type or "copa").strip() or "copa",
        "final_match_id": (str(item.final_match_id).strip() if item.final_match_id else None),
        "formation": (item.formation or "").strip() or None,
        "notes": (item.notes or "").strip() or None,
        "created_by": (current_user or {}).get("usuario") or (current_user or {}).get("nome"),
        "updated_at": _now_iso(),
    }
    try:
        resp = sb.table("trophies").insert(payload).execute()
        rows = getattr(resp, "data", None) or []
        return rows[0] if rows else {"success": True, **payload}
    except Exception as e:
        print(f"[SUPABASE] Erro ao criar trofeu: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao salvar trofeu")


@app.put("/api/trophies/{trophy_id}")
def update_trophy(trophy_id: int, item: TrophyItem, current_user: dict = Depends(require_admin)):
    club_id = _user_club_id(current_user)
    if not club_id:
        raise HTTPException(400, "Clube nao identificado")
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    payload = {
        "tournament_name": (item.tournament_name or "").strip(),
        "season": (item.season or "").strip() or None,
        "trophy_type": (item.trophy_type or "copa").strip() or "copa",
        "final_match_id": (str(item.final_match_id).strip() if item.final_match_id else None),
        "formation": (item.formation or "").strip() or None,
        "notes": (item.notes or "").strip() or None,
        "updated_at": _now_iso(),
    }
    if not payload["tournament_name"]:
        raise HTTPException(400, "Nome do torneio obrigatorio")
    try:
        resp = (
            sb.table("trophies")
            .update(payload)
            .eq("id", trophy_id)
            .eq("club_id", club_id)
            .execute()
        )
        rows = getattr(resp, "data", None) or []
        return rows[0] if rows else {"success": True, "id": trophy_id}
    except Exception as e:
        print(f"[SUPABASE] Erro ao atualizar trofeu: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao atualizar trofeu")


@app.delete("/api/trophies/{trophy_id}")
def delete_trophy(trophy_id: int, current_user: dict = Depends(require_admin)):
    club_id = _user_club_id(current_user)
    sb = get_supabase()
    if not sb:
        raise HTTPException(503, "Supabase nao configurado")
    try:
        sb.table("trophies").delete().eq("id", trophy_id).eq("club_id", club_id).execute()
        return {"success": True}
    except Exception as e:
        print(f"[SUPABASE] Erro ao excluir trofeu: {type(e).__name__}: {e}")
        raise HTTPException(500, "Erro ao excluir trofeu")

# ============================================================
# AGENDA - CRUD
# ============================================================

class AgendaItem(BaseModel):
    opponent: str
    match_date: str  # YYYY-MM-DD
    match_time: Optional[str] = None  # HH:MM
    match_type: str = "liga"  # liga | copa | amistoso
    location: Optional[str] = None
    notes: Optional[str] = None


@app.get("/api/agenda")
def list_agenda(current_user: dict = Depends(get_current_user)):
    club_id = _current_club_id_from_cache()
    sb = get_supabase()
    if sb:
        try:
            resp = (
                sb.table("agenda")
                .select("id,opponent,match_date,match_time,match_type,location,notes")
                .or_(f"club_id.is.null,club_id.eq.{club_id}")
                .order("match_date", desc=False)
                .order("match_time", desc=False)
                .execute()
            )
            rows = getattr(resp, "data", None) or []
            return rows
        except Exception as e:
            print(f"[SUPABASE] Aviso ao listar agenda: {type(e).__name__}: {e}")
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT id, opponent, match_date, match_time, match_type, location, notes "
        "FROM agenda ORDER BY match_date ASC, match_time ASC"
    ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


@app.post("/api/agenda")
def create_agenda(item: AgendaItem, current_user: dict = Depends(get_current_user)):
    club_id = _current_club_id_from_cache()
    sb = get_supabase()
    payload = {"club_id": club_id, **item.dict()}
    if sb:
        try:
            resp = sb.table("agenda").insert(payload).execute()
            rows = getattr(resp, "data", None) or []
            if rows:
                return rows[0]
        except Exception as e:
            print(f"[SUPABASE] Aviso ao criar agenda: {type(e).__name__}: {e}")
    conn = sqlite3.connect(DB_FILE)
    cur = conn.execute(
        "INSERT INTO agenda (opponent, match_date, match_time, match_type, location, notes) "
        "VALUES (?,?,?,?,?,?)",
        (item.opponent, item.match_date, item.match_time, item.match_type, item.location, item.notes)
    )
    new_id = cur.lastrowid
    conn.commit()
    conn.close()
    return {"id": new_id, **item.dict()}


@app.put("/api/agenda/{item_id}")
def update_agenda(item_id: int, item: AgendaItem, current_user: dict = Depends(get_current_user)):
    club_id = _current_club_id_from_cache()
    sb = get_supabase()
    payload = {"club_id": club_id, **item.dict(), "updated_at": _now_iso()}
    if sb:
        try:
            resp = sb.table("agenda").update(payload).eq("id", item_id).eq("club_id", club_id).execute()
            rows = getattr(resp, "data", None) or []
            if rows:
                return rows[0]
        except Exception as e:
            print(f"[SUPABASE] Aviso ao atualizar agenda: {type(e).__name__}: {e}")
    conn = sqlite3.connect(DB_FILE)
    res = conn.execute(
        "UPDATE agenda SET opponent=?, match_date=?, match_time=?, match_type=?, location=?, notes=? WHERE id=?",
        (item.opponent, item.match_date, item.match_time, item.match_type, item.location, item.notes, item_id)
    )
    if res.rowcount == 0:
        conn.close()
        raise HTTPException(404, "Agendamento nao encontrado")
    conn.commit()
    conn.close()
    return {"id": item_id, **item.dict()}


@app.delete("/api/agenda/{item_id}")
def delete_agenda(item_id: int, current_user: dict = Depends(get_current_user)):
    sb = get_supabase()
    if sb:
        try:
            sb.table("agenda").delete().eq("id", item_id).eq("club_id", club_id).execute()
            return {"deleted": item_id}
        except Exception as e:
            print(f"[SUPABASE] Aviso ao excluir agenda: {type(e).__name__}: {e}")
    conn = sqlite3.connect(DB_FILE)
    res = conn.execute("DELETE FROM agenda WHERE id=?", (item_id,))
    if res.rowcount == 0:
        conn.close()
        raise HTTPException(404, "Agendamento nao encontrado")
    conn.commit()
    conn.close()
    return {"deleted": item_id}

# ============================================================
# FRONTEND HTML
# ============================================================

@app.get("/", response_class=HTMLResponse)
def home():
    return HTMLResponse(content=render_html())


def render_html() -> str:
    return r"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Scout Clubs Pro - Análise EA FC</title>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800;900&family=JetBrains+Mono:wght@500;700&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>
:root {
  --green: #00FF73;
  --green-dim: #00ff7333;
  --green-glow: #00ff7366;
  --bg: #000000;
  --bg-2: #0a0a0a;
  --bg-3: #111111;
  --bg-card: #0d0d0d;
  --border: #1a1a1a;
  --border-2: #222;
  --text: #ffffff;
  --text-2: #888;
  --text-3: #555;
  --red: #ff3344;
  --yellow: #ffaa00;
}

* { box-sizing: border-box; margin: 0; padding: 0; }

body {
  font-family: 'Inter', sans-serif;
  background: var(--bg);
  color: var(--text);
  min-height: 100vh;
  overflow-x: hidden;
}

/* HEADER */
.header {
  padding: 16px 20px;
  border-bottom: 1px solid var(--border);
  background: var(--bg);
  position: relative;
  z-index: 50;
}

.header-inner {
  max-width: 1400px;
  margin: 0 auto;
  display: flex;
  justify-content: space-between;
  align-items: center;
}

.logo {
  display: flex;
  align-items: center;
  gap: 10px;
}

.logo-icon {
  width: 40px;
  height: 40px;
  border: 2px solid var(--green);
  border-radius: 50%;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 20px;
}

.logo-text {
  font-size: 18px;
  font-weight: 800;
  letter-spacing: 1px;
}

.logo-text span {
  color: var(--green);
}

.logo-sub {
  font-size: 9px;
  color: var(--text-3);
  letter-spacing: 3px;
  text-transform: uppercase;
}

.btn-sync {
  background: var(--bg-3);
  border: 1px solid var(--border-2);
  color: var(--green);
  padding: 8px 14px;
  border-radius: 8px;
  cursor: pointer;
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 13px;
  transition: all 0.2s;
}

.btn-sync:hover {
  background: var(--green-dim);
  border-color: var(--green);
}

/* CLUB CARD */
.club-card {
  max-width: 1400px;
  margin: 20px auto;
  padding: 0 20px;
}

.club-info {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 20px;
  display: flex;
  align-items: center;
  gap: 16px;
}

.club-shield {
  width: 60px;
  height: 60px;
  background: var(--bg-3);
  border-radius: 12px;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 28px;
  border: 1px solid var(--border-2);
}

.club-shield img {
  width: 100%;
  height: 100%;
  object-fit: cover;
  border-radius: 12px;
}
.club-settings-panel {
  margin-top: 12px;
  padding-top: 12px;
  border-top: 1px solid var(--border);
  max-width: 720px;
}
.club-logo-config {
  display: grid;
  grid-template-columns: 82px minmax(0, 1fr);
  gap: 14px;
  align-items: center;
}
.club-logo-preview {
  width: 82px;
  height: 82px;
  border-radius: 14px;
  border: 1px solid var(--border-2);
  background: var(--bg);
  display: flex;
  align-items: center;
  justify-content: center;
  overflow: hidden;
  color: var(--text-3);
  font-size: 10px;
  text-align: center;
  text-transform: uppercase;
  letter-spacing: 1px;
}
.club-logo-preview img {
  width: 100%;
  height: 100%;
  object-fit: cover;
}
.club-logo-label {
  color: var(--green);
  font-size: 11px;
  font-weight: 900;
  letter-spacing: 2px;
  text-transform: uppercase;
  margin-bottom: 4px;
}
.club-logo-hint {
  color: var(--text-2);
  font-size: 11px;
  line-height: 1.45;
  margin-bottom: 10px;
}
.club-logo-actions {
  display: flex;
  gap: 8px;
  flex-wrap: wrap;
}
.club-image-status {
  color: var(--green);
  font-size: 11px;
  font-weight: 800;
  letter-spacing: 1px;
  text-transform: uppercase;
  display: none;
  margin-top: 8px;
}
@media (max-width: 760px) {
  .club-logo-config { grid-template-columns: 1fr; }
  .club-logo-preview { width: 74px; height: 74px; }
}
.club-name {
  font-size: 22px;
  font-weight: 800;
  letter-spacing: 1px;
}

.club-meta {
  font-size: 12px;
  color: var(--text-2);
  margin-top: 2px;
}

/* TABS */
.tabs {
  max-width: 1400px;
  margin: 0 auto;
  padding: 10px 20px;
  display: flex;
  gap: 8px;
  overflow-x: auto;
  scrollbar-width: none;
  border: 1px solid var(--border);
  border-radius: 50px;
  margin: 20px 20px;
  background: var(--bg-card);
}

.tabs::-webkit-scrollbar { display: none; }

.tab {
  padding: 10px 18px;
  border-radius: 30px;
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 1.5px;
  cursor: pointer;
  white-space: nowrap;
  transition: all 0.2s;
  color: var(--text-3);
  text-transform: uppercase;
}

.tab.active {
  background: var(--green-dim);
  color: var(--green);
  text-shadow: 0 0 10px var(--green);
}

.tab:hover:not(.active) {
  color: var(--text);
}

/* PERIOD FILTER */
.period-filter {
  max-width: 1400px;
  margin: 0 auto 20px;
  padding: 0 20px;
  display: flex;
  gap: 10px;
}

.period {
  padding: 6px 16px;
  border-radius: 20px;
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 1.5px;
  border: 1px solid var(--border-2);
  background: transparent;
  color: var(--text-3);
  cursor: pointer;
  transition: all 0.2s;
}

.period-select { appearance:auto; outline:none; font-family:inherit; text-align:center; }
.period.active {
  border-color: var(--green);
  background: var(--green-dim);
  color: var(--green);
}

/* CONTAINER */
.container {
  max-width: 1400px;
  margin: 0 auto;
  padding: 0 20px 40px;
}

.tab-content {
  display: none;
}

.tab-content.active {
  display: block;
}

/* STATS GRID */
.stats-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
  gap: 12px;
  margin-bottom: 20px;
}

.stat-card {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 24px 16px;
  text-align: center;
  position: relative;
  overflow: hidden;
  transition: all 0.3s;
}

.stat-card:hover {
  border-color: var(--green);
  transform: translateY(-2px);
}

.stat-card.highlight {
  border-color: var(--green);
  background: linear-gradient(180deg, var(--green-dim) 0%, transparent 100%);
}

.stat-value {
  font-size: 38px;
  font-weight: 800;
  letter-spacing: -1px;
  line-height: 1;
  margin-bottom: 8px;
}

.stat-value.green { color: var(--green); }
.stat-value.red { color: var(--red); }
.stat-value.yellow { color: var(--yellow); }
.stat-value.compound {
  font-size: 32px;
  display: flex;
  justify-content: center;
  gap: 6px;
}

.stat-label {
  font-size: 10px;
  color: var(--text-2);
  letter-spacing: 2px;
  text-transform: uppercase;
}

/* CIRCULAR CHARTS */
.circles-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
  gap: 12px;
  margin-bottom: 20px;
}

.circle-card {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 20px;
  display: flex;
  flex-direction: column;
  align-items: center;
}

.circle-svg {
  width: 130px;
  height: 130px;
  position: relative;
}

.circle-svg svg {
  transform: rotate(-90deg);
}

.circle-bg {
  fill: none;
  stroke: var(--border-2);
  stroke-width: 8;
}

.circle-progress {
  fill: none;
  stroke: var(--green);
  stroke-width: 8;
  stroke-linecap: round;
  filter: drop-shadow(0 0 8px var(--green));
  transition: stroke-dasharray 1s ease;
}

.circle-text {
  position: absolute;
  top: 50%;
  left: 50%;
  transform: translate(-50%, -50%);
  font-size: 22px;
  font-weight: 800;
  color: var(--green);
}

.circle-label {
  margin-top: 12px;
  font-size: 11px;
  color: var(--text-2);
  letter-spacing: 2px;
  text-transform: uppercase;
}

/* MVP CARD */
.mvp-card {
  background: var(--bg-card);
  border: 1px solid var(--green);
  border-radius: 16px;
  padding: 24px;
  display: flex;
  align-items: center;
  gap: 24px;
  margin-bottom: 20px;
  position: relative;
  overflow: hidden;
}

.mvp-card::before {
  content: '';
  position: absolute;
  top: 0; left: 0; right: 0;
  height: 1px;
  background: linear-gradient(90deg, transparent, var(--green), transparent);
}

.mvp-rating {
  font-size: 56px;
  font-weight: 900;
  color: var(--green);
  text-shadow: 0 0 20px var(--green);
  line-height: 1;
}

.mvp-info { flex: 1; }
.mvp-name {
  font-size: 22px;
  font-weight: 800;
  letter-spacing: 1px;
}
.mvp-meta {
  font-size: 11px;
  color: var(--text-2);
  margin-top: 4px;
  letter-spacing: 1px;
}

.mvp-stats {
  display: flex;
  gap: 20px;
  margin-top: 12px;
}

.mvp-stat {
  text-align: center;
}

.mvp-stat-value {
  font-size: 18px;
  font-weight: 700;
}

.mvp-stat-label {
  font-size: 9px;
  color: var(--text-2);
  letter-spacing: 1.5px;
  margin-top: 2px;
  text-transform: uppercase;
}

.mvp-badge {
  position: absolute;
  top: 12px;
  right: 16px;
  font-size: 10px;
  letter-spacing: 3px;
  color: var(--green);
}

/* SECTION TITLE */
.section-title {
  font-size: 12px;
  font-weight: 700;
  color: var(--green);
  letter-spacing: 3px;
  text-transform: uppercase;
  margin: 30px 0 14px;
}

/* OPPONENTS LIST */
.opponents-list {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 16px;
  overflow: hidden;
}

.opp-row {
  padding: 14px 20px;
  display: flex;
  justify-content: space-between;
  align-items: center;
  border-bottom: 1px solid var(--border);
}

.opp-row:last-child { border-bottom: none; }

.opp-name {
  font-weight: 700;
  letter-spacing: 1px;
}

.opp-name-small {
  color: var(--text-3);
  font-size: 11px;
  margin-left: 6px;
}

.opp-stats {
  display: flex;
  gap: 30px;
}

.opp-stat {
  display: flex;
  align-items: baseline;
  gap: 4px;
}

.opp-stat-val {
  font-size: 16px;
  font-weight: 700;
}
.opp-stat-val.green { color: var(--green); }
.opp-stat-val.red { color: var(--red); }
.opp-stat-label {
  font-size: 9px;
  color: var(--text-3);
  letter-spacing: 1px;
}

/* PERFORMANCE BARS */
.perf-bars {
  display: flex;
  gap: 8px;
  align-items: flex-end;
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 24px 16px;
  height: 200px;
  overflow-x: auto;
}

.perf-bar {
  display: flex;
  flex-direction: column;
  align-items: center;
  min-width: 50px;
  height: 100%;
  justify-content: flex-end;
}

.perf-bar-bar {
  width: 36px;
  border-radius: 8px 8px 4px 4px;
  margin-bottom: 8px;
  transition: all 0.3s;
}

.perf-bar.win .perf-bar-bar { background: var(--green); box-shadow: 0 0 10px var(--green); }
.perf-bar.draw .perf-bar-bar { background: var(--yellow); }
.perf-bar.loss .perf-bar-bar { background: var(--red); }

.perf-bar-score {
  font-size: 10px;
  font-weight: 700;
  letter-spacing: 1px;
}

.perf-bar-date {
  font-size: 8px;
  color: var(--text-3);
  margin-top: 2px;
}

/* PLAYERS GRID */
.players-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(280px, 1fr));
  gap: 12px;
}

.player-card {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 20px;
  cursor: pointer;
  transition: all 0.2s;
}

.player-card:hover {
  border-color: var(--green);
  transform: translateY(-2px);
}

.player-rating-big {
  font-size: 38px;
  font-weight: 800;
  color: var(--green);
  text-align: center;
  text-shadow: 0 0 15px var(--green);
  line-height: 1;
}

.player-pos {
  text-align: center;
  margin: 6px 0;
}

.player-pos-badge {
  display: inline-block;
  background: var(--green-dim);
  color: var(--green);
  padding: 3px 10px;
  border-radius: 4px;
  font-size: 9px;
  font-weight: 700;
  letter-spacing: 1.5px;
}

.player-name {
  text-align: center;
  font-size: 16px;
  font-weight: 700;
  letter-spacing: 1px;
  margin: 8px 0 12px;
  text-transform: uppercase;
}

.player-stats {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 6px;
  border-top: 1px solid var(--border);
  padding-top: 12px;
}

.player-stat {
  display: flex;
  justify-content: space-between;
  font-size: 11px;
}

.player-stat-label {
  color: var(--text-3);
}

.player-stat-val {
  color: var(--green);
  font-weight: 700;
}

/* MATCHES LIST */
.matches-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.match-card {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 14px 18px;
  display: flex;
  justify-content: space-between;
  align-items: center;
  cursor: pointer;
  transition: all 0.2s;
}

.match-card:hover {
  border-color: var(--green);
}

.match-opp {
  font-weight: 700;
  letter-spacing: 1px;
  font-size: 14px;
}

.match-mom {
  font-size: 10px;
  color: var(--text-2);
  margin-top: 4px;
  letter-spacing: 1px;
}

.match-mom strong {
  color: var(--green);
}

.match-results {
  display: flex;
  gap: 10px;
  align-items: center;
}

.match-badge {
  padding: 4px 10px;
  border-radius: 6px;
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 1px;
  border: 1px solid;
}

.match-badge.v {
  color: var(--green);
  border-color: var(--green-dim);
  background: var(--green-dim);
}

.match-badge.e {
  color: var(--yellow);
  border-color: rgba(255,170,0,0.3);
  background: rgba(255,170,0,0.1);
}

.match-badge.d {
  color: var(--red);
  border-color: rgba(255,51,68,0.3);
  background: rgba(255,51,68,0.1);
}

.match-score {
  font-size: 16px;
  font-weight: 700;
  color: var(--text);
}

/* FORMATION FIELD */
.formation-wrapper {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 20px;
  margin-bottom: 20px;
}

.formation-title {
  text-align: center;
  font-size: 14px;
  font-weight: 700;
  letter-spacing: 3px;
  color: var(--green);
  margin-bottom: 16px;
  text-transform: uppercase;
}

.field {
  position: relative;
  background:
    radial-gradient(ellipse at center, rgba(0,255,115,0.05) 0%, transparent 70%),
    linear-gradient(180deg, #001a0d 0%, #000 100%);
  border: 2px solid var(--green-dim);
  border-radius: 12px;
  height: 600px;
  margin: 0 auto;
  max-width: 480px;
  overflow: hidden;
}

.field::before, .field::after {
  content: '';
  position: absolute;
  border: 1px solid var(--green-dim);
  left: 50%;
  transform: translateX(-50%);
  width: 60%;
}

.field::before {
  top: 0;
  height: 80px;
  border-top: none;
  border-radius: 0 0 8px 8px;
}

.field::after {
  bottom: 0;
  height: 80px;
  border-bottom: none;
  border-radius: 8px 8px 0 0;
}

.field-line {
  position: absolute;
  top: 50%;
  left: 0;
  right: 0;
  height: 1px;
  background: var(--green-dim);
}

.field-circle {
  position: absolute;
  top: 50%;
  left: 50%;
  transform: translate(-50%, -50%);
  width: 80px;
  height: 80px;
  border: 1px solid var(--green-dim);
  border-radius: 50%;
}

.player-on-field {
  position: absolute;
  transform: translate(-50%, -50%);
  display: flex;
  flex-direction: column;
  align-items: center;
}

.player-circle {
  width: 50px;
  height: 50px;
  border: 2px solid var(--green);
  border-radius: 50%;
  background: rgba(0,0,0,0.7);
  display: flex;
  align-items: center;
  justify-content: center;
  color: var(--green);
  font-size: 14px;
  font-weight: 700;
  text-shadow: 0 0 8px var(--green);
  box-shadow: 0 0 15px var(--green-glow);
}

.player-circle-name {
  font-size: 9px;
  color: var(--text);
  margin-top: 4px;
  text-align: center;
  background: rgba(0,0,0,0.6);
  padding: 1px 6px;
  border-radius: 4px;
  white-space: nowrap;
  letter-spacing: 0.5px;
}

.formation-label {
  text-align: center;
  margin-top: 16px;
  color: var(--text-2);
  font-size: 11px;
  letter-spacing: 2px;
}

/* MODAL */
.modal-bg {
  display: none;
  position: fixed;
  inset: 0;
  background: rgba(0,0,0,0.85);
  z-index: 1000;
  backdrop-filter: blur(8px);
  animation: fadeIn 0.2s;
}

.modal-bg.active { display: flex; align-items: center; justify-content: center; padding: 20px; }

.modal-box {
  background: var(--bg-2);
  border: 1px solid var(--green-dim);
  border-radius: 16px;
  padding: 28px;
  max-width: 980px;
  width: 100%;
  max-height: 85vh;
  overflow-y: auto;
  overflow-x: hidden;
  box-shadow: 0 0 40px var(--green-dim);
  animation: slideUp 0.3s;
}

.modal-close {
  float: right;
  background: var(--bg-3);
  border: 1px solid var(--border-2);
  color: var(--text);
  width: 32px;
  height: 32px;
  border-radius: 50%;
  cursor: pointer;
  font-size: 18px;
}

.modal-content {
  margin-top: 10px;
  line-height: 1.7;
}

.modal-content h2 { font-size: 18px; color: var(--green); margin: 12px 0 8px; }
.modal-content h3 { font-size: 15px; margin: 14px 0 6px; color: var(--green); }
.modal-content p { margin-bottom: 10px; color: var(--text-2); }
.modal-content strong { color: var(--green); }
.modal-content ul { padding-left: 20px; margin-bottom: 10px; }
.modal-content li { color: var(--text-2); margin-bottom: 4px; }
.match-report { background:linear-gradient(180deg, rgba(0,255,115,.08), rgba(0,0,0,.2)); border:1px solid var(--green-dim); border-radius:12px; padding:16px; color:var(--text); }
.match-report-head { display:grid; grid-template-columns:1fr auto 1fr; align-items:center; gap:10px; }
.match-report .team-name { font-size:15px; font-weight:900; line-height:1.1; overflow-wrap:anywhere; text-transform:uppercase; }
.match-report .team-name.right { text-align:right; }
.match-report .score-box { min-width:88px; text-align:center; border:1px solid var(--border); border-radius:10px; padding:8px; background:rgba(0,0,0,.34); }
.match-report .score { font-size:28px; line-height:1; font-weight:900; color:var(--green); }
.match-report .result { margin-top:5px; font-size:10px; font-weight:900; letter-spacing:.8px; text-transform:uppercase; }
.match-report .result.v { color:var(--green); }
.match-report .result.e { color:var(--yellow); }
.match-report .result.d { color:var(--red); }
.match-report-meta { display:grid; grid-template-columns:repeat(4, minmax(0,1fr)); gap:6px; margin:10px 0 8px; }
.match-report-meta span { border:1px solid var(--border); border-radius:7px; padding:6px 4px; text-align:center; font-size:10px; font-weight:800; color:var(--text-2); overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.match-report-meta .id { grid-column: span 2; }
.match-report-sub { color:var(--text-2); font-size:11px; text-align:center; margin:4px 0 10px; overflow-wrap:anywhere; }
.match-report-players { display:grid; grid-template-columns:1fr; gap:4px; }
.report-player { display:grid; grid-template-columns:24px minmax(0,1fr) 36px 44px 44px; gap:6px; align-items:center; min-height:25px; padding:4px 6px; border:1px solid rgba(255,255,255,.08); border-radius:7px; background:rgba(0,0,0,.24); }
.report-player .n { color:var(--text-3); font-size:10px; font-weight:900; }
.report-player .name { font-size:12px; font-weight:800; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.report-player .pos { color:var(--text-2); font-size:10px; text-align:center; }
.report-player .ga { color:var(--text-2); font-size:10px; font-weight:800; text-align:center; white-space:nowrap; }
.report-player .grade { color:var(--green); font-size:13px; font-weight:900; text-align:right; }

@keyframes fadeIn { from { opacity: 0; } to { opacity: 1; } }
@keyframes slideUp { from { transform: translateY(20px); opacity: 0; } to { transform: translateY(0); opacity: 1; } }


.match-player-cards { display:none; }
.match-table-wrap { width:100%; overflow-x:auto; }
@media (max-width: 640px) {
  .modal-bg.active { align-items:flex-start; padding:12px 8px; }
  .modal-box { width:calc(100vw - 16px); max-width:calc(100vw - 16px); padding:16px; max-height:88vh; }
  .modal-content h2 { font-size:18px; line-height:1.25; overflow-wrap:anywhere; }
  .modal-content p { font-size:14px; overflow-wrap:anywhere; }
  .modal-content .analytics-cards { grid-template-columns:1fr 1fr; }
  .match-player-cards { display:grid; gap:10px; }
  .match-table-wrap { display:none; }
  .match-player-card { background:rgba(0,255,115,.055); border:1px solid var(--border); border-radius:10px; padding:12px; }
  .mp-top { display:grid; grid-template-columns:28px 1fr auto; gap:8px; align-items:center; }
  .mp-rank { width:24px; height:24px; display:inline-flex; align-items:center; justify-content:center; border-radius:6px; background:var(--green-dim); color:var(--green); font-weight:800; }
  .mp-top strong { overflow-wrap:anywhere; color:var(--text); }
  .mp-meta { color:var(--text-2); font-size:12px; margin:4px 0 10px; }
  .mp-grid { display:grid; grid-template-columns:repeat(3,1fr); gap:6px; font-size:11px; color:var(--text-2); }
  .mp-grid span { background:rgba(0,0,0,.25); border:1px solid rgba(255,255,255,.06); border-radius:6px; padding:6px; text-align:center; }
  .mp-grid b { display:block; color:var(--green); font-size:13px; margin-top:2px; }
  .modal-box:has(.match-report) { width:calc(100vw - 10px); max-width:calc(100vw - 10px); padding:8px; max-height:none; }
  .modal-content:has(.match-report) { margin-top:4px; line-height:1.2; }
  .match-report { padding:14px; border-radius:11px; min-height:min(680px, calc(100dvh - 120px)); display:flex; flex-direction:column; }
  .match-report-head { gap:8px; grid-template-columns:minmax(0,1fr) 92px minmax(0,1fr); }
  .match-report .team-name { font-size:13px; }
  .match-report .score-box { min-width:0; padding:8px 5px; border-radius:9px; }
  .match-report .score { font-size:30px; }
  .match-report .result { font-size:9px; margin-top:4px; }
  .match-report-meta { grid-template-columns:repeat(3, minmax(0,1fr)); gap:5px; margin:10px 0 8px; }
  .match-report-meta span { font-size:10px; padding:6px 3px; border-radius:6px; }
  .match-report-meta .id { grid-column:1/-1; white-space:normal; overflow-wrap:anywhere; text-overflow:clip; }
  .match-report-sub { font-size:11px; margin:4px 0 9px; }
  .match-report-players { display:flex; flex-direction:column; justify-content:flex-start; gap:6px; flex:0 0 auto; min-height:0; }
  .report-player { grid-template-columns:22px minmax(0,1fr) 36px 44px 44px; gap:5px; min-height:32px; padding:5px 7px; border-radius:7px; }
  .report-player .n, .report-player .pos, .report-player .ga { font-size:9px; }
  .report-player .name { font-size:13px; }
  .report-player .grade { font-size:14px; }
}
/* SYNC PROGRESS */
.sync-progress {
  display: none;
  background: var(--bg-card);
  border: 2px solid var(--green);
  border-radius: 16px;
  padding: 24px;
  margin: 20px;
  box-shadow: 0 0 30px var(--green-glow);
}

.sync-progress.active { display: block; }

.sync-title {
  font-size: 15px;
  font-weight: 700;
  color: var(--green);
  margin-bottom: 4px;
  letter-spacing: 1px;
}

.sync-step {
  font-size: 11px;
  color: var(--text-2);
  margin-bottom: 14px;
  letter-spacing: 1px;
}

.sync-progress-bar {
  height: 6px;
  background: var(--border-2);
  border-radius: 3px;
  overflow: hidden;
  margin-bottom: 14px;
}

.sync-progress-fill {
  height: 100%;
  background: linear-gradient(90deg, var(--green), #00cc5c);
  border-radius: 3px;
  width: 0%;
  transition: width 0.4s;
  box-shadow: 0 0 10px var(--green);
}

.sync-log {
  background: #000;
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 14px;
  max-height: 200px;
  overflow-y: auto;
  overflow-x: hidden;
  font-family: 'JetBrains Mono', monospace;
  font-size: 11px;
  line-height: 1.5;
}

.sync-log-line {
  color: var(--green);
  margin-bottom: 2px;
}

/* EMPTY STATE */
.empty-state {
  text-align: center;
  padding: 100px 20px;
}

.empty-icon {
  font-size: 80px;
  margin-bottom: 20px;
  filter: drop-shadow(0 0 15px var(--green));
}

.empty-title {
  font-size: 24px;
  font-weight: 700;
  margin-bottom: 8px;
}

.empty-text {
  color: var(--text-2);
  margin-bottom: 20px;
}

.btn-primary {
  background: var(--green);
  color: #000;
  border: none;
  padding: 12px 24px;
  border-radius: 8px;
  font-weight: 700;
  cursor: pointer;
  font-size: 14px;
  letter-spacing: 1px;
  text-transform: uppercase;
  box-shadow: 0 0 20px var(--green-glow);
}

/* LOADING */
.loading {
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 60px 20px;
  color: var(--text-2);
}

.spinner {
  width: 40px;
  height: 40px;
  border: 3px solid var(--border-2);
  border-top-color: var(--green);
  border-radius: 50%;
  animation: spin 0.8s linear infinite;
  margin-right: 16px;
}

@keyframes spin { to { transform: rotate(360deg); } }

/* CONFRONTS */
.confronts-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
  gap: 12px;
}

.confront-filter {
  display: flex;
  gap: 10px;
  align-items: center;
  flex-wrap: wrap;
  margin: 0 0 14px;
}

.confront-search {
  width: min(520px, 100%);
  background: var(--bg-3);
  border: 1px solid var(--border);
  color: var(--text);
  border-radius: 10px;
  padding: 10px 12px;
  font-size: 13px;
  font-family: inherit;
  outline: none;
}

.confront-search:focus {
  border-color: var(--green);
  box-shadow: 0 0 0 2px rgba(0,255,115,0.12);
}

.confront-card {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 16px;
  display: flex;
  justify-content: space-between;
  align-items: center;
}

.confront-name {
  font-weight: 700;
  letter-spacing: 1px;
  font-size: 14px;
}

.confront-vs {
  display: flex;
  gap: 8px;
}

.vs-tag {
  padding: 4px 10px;
  border-radius: 6px;
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 1px;
  border: 1px solid;
}

.vs-tag.v { color: var(--green); border-color: var(--green-dim); background: var(--green-dim); }
.vs-tag.e { color: var(--yellow); border-color: rgba(255,170,0,0.3); background: rgba(255,170,0,0.1); }
.vs-tag.d { color: var(--red); border-color: rgba(255,51,68,0.3); background: rgba(255,51,68,0.1); }

/* COMPARAR */
.compare-grid {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 24px;
  margin-top: 16px;
}
.compare-pick {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 16px;
}
.compare-pick select {
  width: 100%;
  padding: 10px 12px;
  background: var(--bg);
  color: var(--text);
  border: 1px solid var(--border);
  border-radius: 8px;
  margin-bottom: 12px;
  font-size: 14px;
}
.compare-bars {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 18px;
  margin-top: 18px;
}
.compare-bar-row {
  display: grid;
  grid-template-columns: 80px 1fr 100px 1fr 80px;
  align-items: center;
  gap: 8px;
  margin: 10px 0;
  font-size: 12px;
}
.compare-bar-label {
  text-align: center;
  text-transform: uppercase;
  letter-spacing: 1px;
  color: var(--text-2);
  font-size: 11px;
}
.compare-bar {
  height: 16px;
  background: rgba(0,255,115,0.08);
  border-radius: 4px;
  position: relative;
  overflow: hidden;
}
.compare-bar.left .fill { right: 0; }
.compare-bar.right .fill { left: 0; }
.compare-bar .fill {
  position: absolute;
  top: 0;
  bottom: 0;
  background: var(--green);
  box-shadow: 0 0 8px var(--green-glow);
}
.compare-bar-val {
  font-weight: 700;
  color: var(--text);
}
.compare-bar-val.left { text-align: right; }
.compare-bar-val.right { text-align: left; }

/* PLAYER DETAIL MODAL */
.player-detail h2 { margin: 0 0 4px; }
.player-detail .pos-tag {
  display: inline-block;
  padding: 4px 10px;
  background: var(--green-dim);
  color: var(--green);
  border-radius: 6px;
  font-size: 11px;
  letter-spacing: 1px;
  text-transform: uppercase;
  font-weight: 700;
}
.detail-grid {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 10px;
  margin: 16px 0 24px;
}
.detail-stat {
  background: rgba(0,255,115,0.05);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 10px;
  text-align: center;
}
.detail-stat .v { font-size: 20px; font-weight: 700; color: var(--green); }
.detail-stat .l { font-size: 10px; text-transform: uppercase; color: var(--text-2); letter-spacing: 1px; }

.history-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12px;
  margin-top: 8px;
}
.history-table th {
  text-align: left;
  padding: 8px 6px;
  border-bottom: 1px solid var(--border);
  color: var(--text-2);
  text-transform: uppercase;
  font-size: 10px;
  letter-spacing: 1px;
}
.history-table td {
  padding: 8px 6px;
  border-bottom: 1px solid rgba(255,255,255,0.04);
}
.history-table tr:hover { background: rgba(0,255,115,0.04); }
.compact-match-table {
  table-layout: fixed;
  min-width: 0 !important;
  width: 100%;
}
.compact-match-table th,
.compact-match-table td {
  text-align: left;
  padding: 7px 4px;
}
.compact-match-table th:nth-child(1),
.compact-match-table td:nth-child(1) { width: 28px; }
.compact-match-table th:nth-child(2),
.compact-match-table td:nth-child(2) {
  width: auto;
  min-width: 0;
}
.compact-match-table th:nth-child(3),
.compact-match-table td:nth-child(3) { width: 36px; }
.compact-match-table th:nth-child(4),
.compact-match-table td:nth-child(4),
.compact-match-table th:nth-child(5),
.compact-match-table td:nth-child(5),
.compact-match-table th:nth-child(6),
.compact-match-table td:nth-child(6),
.compact-match-table th:nth-child(7),
.compact-match-table td:nth-child(7) {
  width: 36px;
  text-align: center;
}
.compact-match-table td:nth-child(2) strong {
  display: block;
  max-width: 100%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.compact-match-table .compact-rating {
  color: var(--green);
  font-size: 16px;
  font-weight: 800;
  line-height: 1;
}
.compact-match-table .compact-count {
  color: var(--text);
  font-size: 14px;
  font-weight: 800;
  line-height: 1;
}
.tag {
  display: inline-block;
  padding: 2px 8px;
  border-radius: 4px;
  font-size: 10px;
  font-weight: 700;
  letter-spacing: 1px;
  text-transform: uppercase;
}
.tag.liga { background: rgba(0,255,115,0.1); color: var(--green); border: 1px solid var(--green-dim); }
.tag.copa { background: rgba(255,170,0,0.1); color: var(--yellow); border: 1px solid rgba(255,170,0,0.3); }
.tag.amistoso { background: rgba(120,120,120,0.15); color: var(--text-2); border: 1px solid var(--border); }
.tag.v { background: rgba(0,255,115,0.15); color: var(--green); }
.tag.e { background: rgba(255,170,0,0.15); color: var(--yellow); }
.tag.d { background: rgba(255,51,68,0.15); color: var(--red); }
.sofi {
  font-weight: 800;
  font-size: 14px;
  color: var(--green);
}

.analytics-hero {
  display: grid;
  grid-template-columns: 1fr auto;
  gap: 18px;
  align-items: center;
  padding-bottom: 18px;
  border-bottom: 1px solid var(--border);
}
.analytics-score {
  width: 104px;
  height: 104px;
  border: 2px solid var(--green);
  border-radius: 50%;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  color: var(--green);
  box-shadow: 0 0 20px var(--green-glow);
}
.analytics-score .num { font-size: 30px; font-weight: 900; line-height: 1; }
.analytics-score .lab { font-size: 9px; letter-spacing: 1px; text-transform: uppercase; color: var(--text-2); }
.analytics-cards {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(108px, 1fr));
  gap: 8px;
  margin: 16px 0;
}
.analytics-card {
  background: rgba(0,255,115,0.05);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 10px;
  text-align: center;
}
.analytics-card .v { font-size: 19px; font-weight: 800; color: var(--green); }
.analytics-card .l { font-size: 9px; text-transform: uppercase; color: var(--text-2); letter-spacing: 1px; margin-top: 2px; }
.analytics-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 12px;
  margin: 16px 0;
  width: 100%;
  overflow: hidden;
}
.chart-box {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 12px;
  height: 260px;
  min-height: 260px;
  max-height: 260px;
  overflow: hidden;
  position: relative;
}
.chart-box.wide {
  grid-column: span 2;
  height: 360px;
  min-height: 360px;
  max-height: 360px;
}
.chart-box canvas {
  display: block;
  width: 100% !important;
  height: 210px !important;
  max-height: 210px !important;
}
.chart-box.wide canvas {
  height: 310px !important;
  max-height: 310px !important;
}
.chart-title {
  font-size: 10px;
  color: var(--green);
  letter-spacing: 2px;
  text-transform: uppercase;
  margin-bottom: 8px;
}
.heatmap-wrap {
  display: grid;
  grid-template-columns: 260px 1fr;
  gap: 14px;
  align-items: stretch;
}
.heatmap-field {
  display: grid;
  grid-template-columns: repeat(3, 1fr);
  grid-template-rows: repeat(3, 1fr);
  height: 360px;
  border: 2px solid var(--green-dim);
  border-radius: 12px;
  overflow: hidden;
  background: linear-gradient(180deg, #001a0d, #000);
}
.heat-zone {
  border: 1px solid rgba(0,255,115,0.14);
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 9px;
  text-transform: uppercase;
  letter-spacing: 1px;
  color: rgba(255,255,255,0.62);
}
.analytics-note {
  color: var(--text-2);
  font-size: 12px;
  line-height: 1.6;
}
.mini-insights {
  display: grid;
  gap: 8px;
}
.mini-insight {
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 10px;
  background: rgba(255,255,255,0.02);
}
.mini-insight .k { color: var(--text-2); font-size: 10px; text-transform: uppercase; letter-spacing: 1px; }
.mini-insight .v { color: var(--text); font-weight: 700; margin-top: 3px; }


/* OPPONENT SCOUT */
.opponent-form { background: var(--bg-card); border: 1px solid var(--border); border-radius: 12px; padding: 16px; margin-bottom: 18px; display: grid; grid-template-columns: repeat(5, 1fr); gap: 10px; }
.opponent-form input { background: var(--bg); color: var(--text); border: 1px solid var(--border); border-radius: 8px; padding: 11px 12px; font-size: 13px; font-family: inherit; min-width: 0; }
.opponent-form .full { grid-column: 1 / -1; display:flex; justify-content:flex-end; gap:10px; flex-wrap:wrap; }
.opponent-results { display:grid; gap:14px; }
.opponent-card { background: var(--bg-card); border: 1px solid var(--border); border-radius: 12px; padding: 16px; }
.opponent-head { display:flex; align-items:flex-start; justify-content:space-between; gap:12px; margin-bottom:12px; }
.opponent-name { font-size:20px; font-weight:900; letter-spacing:.5px; }
.opponent-style { color:var(--text-2); font-size:12px; margin-top:3px; }
.opponent-grade { min-width:74px; height:74px; border:2px solid var(--green); border-radius:50%; display:flex; flex-direction:column; align-items:center; justify-content:center; color:var(--green); box-shadow:0 0 18px var(--green-dim); }
.opponent-grade .rank { font-size:24px; font-weight:900; line-height:1; }
.opponent-grade .score { font-size:10px; color:var(--text-2); letter-spacing:1px; margin-top:3px; }
.opponent-table-wrap { overflow-x:auto; border:1px solid var(--border); border-radius:10px; margin:12px 0; }
.opponent-table { width:100%; min-width:760px; border-collapse:collapse; font-size:12px; }
.opponent-table th { text-align:left; color:var(--text-2); font-size:10px; letter-spacing:1.5px; text-transform:uppercase; padding:9px 10px; border-bottom:1px solid var(--border); }
.opponent-table td { padding:10px; border-bottom:1px solid rgba(255,255,255,0.04); vertical-align:top; }
.opponent-table tr:last-child td { border-bottom:none; }
.opponent-history-tools { display:flex; align-items:center; justify-content:space-between; gap:10px; margin-bottom:10px; flex-wrap:wrap; }
.opponent-history-search { flex:1 1 240px; background:var(--bg); color:var(--text); border:1px solid var(--border); border-radius:10px; padding:11px 12px; font:inherit; font-size:13px; min-width:0; }
.opponent-history-hint { color:var(--text-2); font-size:11px; letter-spacing:.5px; text-transform:uppercase; }
.opponent-history-table { min-width:920px; }
.opponent-history-table th, .opponent-history-table td,
.opponent-games-table th, .opponent-games-table td { border-right:1px solid rgba(255,255,255,.22); border-bottom:1px solid rgba(255,255,255,.16); padding:7px 9px; }
.opponent-history-table th:last-child, .opponent-history-table td:last-child,
.opponent-games-table th:last-child, .opponent-games-table td:last-child { border-right:0; }
.opponent-history-table tr:last-child td,
.opponent-games-table tr:last-child td { border-bottom:0; }
.opponent-link { appearance:none; background:none; border:0; color:var(--green); font:inherit; font-weight:900; padding:0; cursor:pointer; text-align:left; overflow-wrap:anywhere; }
.opponent-link:hover { text-decoration:underline; text-shadow:0 0 10px var(--green-glow); }
.market-search { background:var(--bg-card); border:1px solid var(--border); border-radius:12px; padding:14px; display:grid; grid-template-columns:minmax(160px,1fr) minmax(160px,1fr) auto; gap:10px; margin-bottom:16px; }
.market-search input { background:var(--bg); color:var(--text); border:1px solid var(--border); border-radius:10px; padding:12px; font:inherit; min-width:0; }
.market-player-head { display:flex; align-items:flex-start; justify-content:space-between; gap:12px; margin:4px 0 14px; flex-wrap:wrap; }
.market-player-name { font-size:24px; font-weight:900; color:var(--text); }
.market-player-meta { color:var(--text-2); font-size:12px; margin-top:3px; }
.market-decision { border:1px solid rgba(0,255,115,.28); background:rgba(0,255,115,.07); border-radius:12px; padding:12px; color:var(--text); line-height:1.45; margin-bottom:14px; }
.market-club-link { appearance:none; border:0; background:none; color:var(--green); font:inherit; font-weight:900; padding:0; text-align:left; cursor:pointer; overflow-wrap:anywhere; }
.market-club-link:hover { text-decoration:underline; }
.market-table { min-width:1080px; }
.market-table th, .market-table td { border-right:1px solid rgba(255,255,255,.16); border-bottom:1px solid rgba(255,255,255,.12); padding:7px 9px; }
.market-table th:last-child, .market-table td:last-child { border-right:0; }
.market-table tr:last-child td { border-bottom:0; }
.result-sequence { display:flex; gap:4px; flex-wrap:wrap; align-items:center; max-width:190px; }
.result-dot { min-width:19px; height:19px; padding:0 5px; display:inline-flex; align-items:center; justify-content:center; border-radius:6px; border:1px solid var(--border); color:var(--text-2); font-size:10px; font-weight:900; }
.result-dot.v { color:var(--green); border-color:rgba(0,255,115,.35); background:rgba(0,255,115,.08); }
.result-dot.e { color:var(--yellow); border-color:rgba(255,204,0,.35); background:rgba(255,204,0,.08); }
.result-dot.d { color:var(--red); border-color:rgba(255,65,65,.35); background:rgba(255,65,65,.08); }
.scout-pill { display:inline-block; padding:3px 8px; border-radius:999px; background:var(--green-dim); color:var(--green); border:1px solid rgba(0,255,115,.25); font-size:10px; font-weight:800; letter-spacing:1px; text-transform:uppercase; }
.scout-cols { display:grid; grid-template-columns:1fr 1fr 1.4fr; gap:12px; }
.scout-box { background:rgba(255,255,255,0.025); border:1px solid var(--border); border-radius:10px; padding:12px; min-height:96px; }
.scout-box h4 { color:var(--green); font-size:11px; text-transform:uppercase; letter-spacing:2px; margin-bottom:8px; }
.scout-box ul { padding-left:17px; color:var(--text-2); font-size:12px; line-height:1.5; }
.scout-box p { color:var(--text-2); font-size:12px; line-height:1.55; }
@media (max-width: 900px) { .opponent-form { grid-template-columns:1fr 1fr; } .scout-cols { grid-template-columns:1fr; } }
@media (max-width: 560px) {
  .opponent-form { grid-template-columns:1fr; }
  .opponent-card { padding:12px; overflow:hidden; }
  .opponent-head { align-items:flex-start; }
  .opponent-name { font-size:17px; overflow-wrap:anywhere; }
  .opponent-style { font-size:10px; line-height:1.35; }
  .opponent-grade { min-width:58px; width:58px; height:58px; }
  .opponent-grade .rank { font-size:20px; }
  .opponent-grade .score { font-size:8px; }
  .opponent-history-tools { align-items:stretch; }
  .opponent-history-search { flex-basis:100%; }
  .market-search { grid-template-columns:1fr; }
  .market-player-name { font-size:20px; }
  .opponent-table-wrap { border:0; overflow:visible; }
  .opponent-table, .opponent-table tbody, .opponent-table tr, .opponent-table td { display:block; width:100%; min-width:0; }
  .opponent-table thead { display:none; }
  .opponent-table tr { display:grid; grid-template-columns:1fr 1fr; gap:8px; }
  .opponent-table td { padding:8px; border:1px solid var(--border); border-radius:8px; background:rgba(255,255,255,0.025); font-size:11px; overflow-wrap:anywhere; }
  .opponent-table td::before { content: attr(data-label); display:block; color:var(--green); font-size:9px; text-transform:uppercase; letter-spacing:1px; margin-bottom:3px; }
  .opponent-table td:last-child { grid-column:1 / -1; }
  .result-sequence { max-width:none; }
}

/* AUTH */
.auth-shell {
  max-width: 520px;
  margin: 70px auto;
  padding: 0 20px;
}
.auth-card {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 24px;
  box-shadow: 0 0 35px rgba(0,255,115,0.12);
}
.auth-card h1 {
  font-size: 22px;
  margin-bottom: 6px;
  color: var(--green);
}
.auth-card p {
  color: var(--text-2);
  font-size: 13px;
  margin-bottom: 18px;
}
.auth-field {
  display: grid;
  gap: 6px;
  margin-bottom: 12px;
}
.auth-field label {
  color: var(--text-2);
  font-size: 10px;
  letter-spacing: 1.5px;
  text-transform: uppercase;
  font-weight: 700;
}
.auth-field input {
  background: #000;
  color: var(--text);
  border: 1px solid var(--border-2);
  border-radius: 8px;
  padding: 12px;
  font-family: inherit;
  font-size: 14px;
}
.auth-actions {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
  margin-top: 14px;
}
.auth-link {
  background: transparent;
  border: 0;
  color: var(--green);
  cursor: pointer;
  font-weight: 700;
  letter-spacing: 1px;
}
.auth-error {
  display: none;
  margin-top: 12px;
  padding: 10px 12px;
  border: 1px solid rgba(255,51,68,0.35);
  background: rgba(255,51,68,0.08);
  color: var(--red);
  border-radius: 8px;
  font-size: 13px;
}
.auth-error.success {
  border-color: var(--green-dim);
  background: rgba(0,255,115,0.08);
  color: var(--green);
}
.auth-user-box {
  display: flex;
  align-items: center;
  gap: 8px;
  color: var(--text-2);
  font-size: 12px;
}
.auth-user-pill {
  border: 1px solid var(--border-2);
  background: var(--bg-3);
  border-radius: 8px;
  padding: 8px 10px;
  color: var(--text);
}
.auth-role {
  color: var(--green);
  text-transform: uppercase;
  font-weight: 800;
  letter-spacing: 1px;
}
@media (max-width: 768px) {
  .auth-shell { margin: 36px auto; }
  .auth-card { padding: 18px; }
  .auth-user-box { width: 100%; justify-content: flex-end; }
}
/* AGENDA */
.agenda-form {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 16px;
  margin-bottom: 16px;
  display: grid;
  grid-template-columns: repeat(6, 1fr);
  gap: 10px;
}
.agenda-form input,
.agenda-form select,
.agenda-form textarea {
  background: var(--bg);
  color: var(--text);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 10px;
  font-size: 13px;
  font-family: inherit;
}
.agenda-form textarea { grid-column: span 6; min-height: 60px; resize: vertical; }
.agenda-form .full { grid-column: span 6; display: flex; gap: 8px; justify-content: flex-end; }
.agenda-list {
  display: grid;
  gap: 10px;
}
.agenda-row {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 14px 16px;
  display: grid;
  grid-template-columns: 100px 1fr auto auto;
  align-items: center;
  gap: 14px;
}
.agenda-date {
  text-align: center;
  background: rgba(0,255,115,0.1);
  border: 1px solid var(--green-dim);
  border-radius: 8px;
  padding: 6px;
}
.agenda-date .d { font-size: 22px; font-weight: 800; color: var(--green); line-height: 1; }
.agenda-date .m { font-size: 10px; text-transform: uppercase; letter-spacing: 1px; color: var(--text-2); margin-top: 2px; }
.agenda-info .opp { font-size: 16px; font-weight: 700; }
.agenda-info .meta { color: var(--text-2); font-size: 12px; margin-top: 2px; }
.btn-mini {
  background: transparent;
  border: 1px solid var(--border);
  color: var(--text);
  padding: 6px 10px;
  border-radius: 6px;
  font-size: 11px;
  cursor: pointer;
  text-transform: uppercase;
  letter-spacing: 1px;
}
.btn-mini:hover { border-color: var(--green); color: var(--green); }
.btn-mini.danger:hover { border-color: var(--red); color: var(--red); }

.profile-list {
  display: grid;
  gap: 8px;
}
.profile-row {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 12px;
  display: grid;
  grid-template-columns: minmax(220px, 1.4fr) repeat(5, minmax(130px, 1fr)) minmax(160px, 1fr) auto;
  gap: 10px;
  align-items: center;
}
.profile-name { font-weight: 800; font-size: 14px; }
.profile-meta { color: var(--text-2); font-size: 11px; margin-top: 3px; line-height: 1.35; }
.profile-row select, .profile-row input {
  background: var(--bg);
  color: var(--text);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 9px 10px;
  font-family: inherit;
  font-size: 12px;
}
@media (max-width: 900px) {
  .profile-row { grid-template-columns: 1fr; }
  .profile-row .btn-mini { width: 100%; }
}


.period-dropdown { position: relative; display: inline-flex; }
.period-menu-btn { min-width: 150px; }
.period-menu {
  display: none;
  position: absolute;
  top: calc(100% + 8px);
  left: 0;
  z-index: 50;
  min-width: 180px;
  background: #050505;
  border: 1px solid var(--green);
  border-radius: 10px;
  padding: 8px;
  box-shadow: 0 12px 28px rgba(0,0,0,.55), 0 0 22px var(--green-glow);
  max-height: 320px;
  overflow-y: auto;
}
.period-dropdown:hover .period-menu,
.period-dropdown:focus-within .period-menu,
.period-dropdown.open .period-menu { display: grid; gap: 6px; }
.period-menu-item {
  background: transparent;
  color: var(--text);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 10px 12px;
  text-align: left;
  font-family: inherit;
  font-size: 12px;
  font-weight: 800;
  letter-spacing: 1px;
  text-transform: uppercase;
  cursor: pointer;
}
.period-menu-item:hover,
.period-menu-item.active { border-color: var(--green); color: var(--green); background: var(--green-dim); }
.monthly-winrate-chart {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 18px;
  margin: 22px 0;
}
.monthly-winrate-subtitle { color: var(--text-2); font-size: 12px; margin: -6px 0 16px; }
.monthly-winrate-bars {
  height: 245px;
  display: flex;
  align-items: flex-end;
  gap: 10px;
  overflow-x: auto;
  padding: 22px 4px 0;
  border-bottom: 1px solid var(--border);
  background: repeating-linear-gradient(to top, transparent 0, transparent 48px, rgba(255,255,255,.06) 49px);
}
.monthly-winrate-col { min-width: 54px; height: 100%; display: flex; flex-direction: column; justify-content: flex-end; align-items: center; gap: 7px; }
.monthly-winrate-value { color: var(--green); font-size: 12px; font-weight: 800; }
.monthly-winrate-bar { width: 34px; min-height: 3px; border-radius: 7px 7px 2px 2px; background: linear-gradient(180deg, #52ff9c, var(--green)); box-shadow: 0 0 12px var(--green-glow); }
.monthly-winrate-label { color: var(--text-2); font-size: 10px; font-weight: 800; letter-spacing: .5px; white-space: nowrap; }
@media (max-width: 640px) { .monthly-winrate-chart { padding: 14px; } .monthly-winrate-bars { gap: 7px; } }
@media (max-width: 640px) {
  .period-dropdown { width: 100%; }
  .period-menu-btn { width: 100%; }
  .period-menu { width: 100%; }
}
/* RESPONSIVE */
@media (max-width: 768px) {
  .stats-grid { grid-template-columns: repeat(2, 1fr); }
  .stat-value { font-size: 28px; }
  .mvp-rating { font-size: 42px; }
  .field { height: 500px; }
  .player-circle { width: 42px; height: 42px; font-size: 12px; }
  .analytics-hero { grid-template-columns: 1fr; }
  .analytics-cards { grid-template-columns: repeat(2, 1fr); }
  .analytics-grid { grid-template-columns: 1fr; }
  .chart-box.wide { grid-column: span 1; }
  .heatmap-wrap { grid-template-columns: 1fr; }
  .heatmap-field { height: 320px; }
}



/* PLAYSTYLE / ARCHETYPE ICONS */
.style-icon {
  width: 48px;
  height: 48px;
  min-width: 48px;
  border-radius: 12px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  color: #07140c;
  background: linear-gradient(135deg, #d9bd66, #fff8dc);
  border: 1px solid rgba(255,255,255,0.35);
  box-shadow: 0 0 16px rgba(0,255,115,0.18);
  font-size: 24px;
  font-weight: 900;
  transform: rotate(45deg);
}
.style-icon span { transform: rotate(-45deg); display:inline-block; }
.style-icon.plus { background: linear-gradient(135deg, #f3f3f3, #ffffff); color:#050505; }
.style-card-head { display:flex; align-items:center; gap:12px; margin-bottom:10px; }
.style-card-title { font-size:18px; font-weight:900; color:var(--text); line-height:1.15; }
.style-card-code { font-size:9px; color:var(--text-3); letter-spacing:1px; text-transform:uppercase; margin-top:3px; }
.style-card-group { color:var(--green); font-size:10px; text-transform:uppercase; letter-spacing:1.6px; margin-bottom:8px; font-weight:800; }
.history-guard-note { color:var(--green); font-size:11px; letter-spacing:1px; margin-top:4px; text-transform:uppercase; }
@media (max-width: 640px) { .style-icon { width:40px; height:40px; min-width:40px; font-size:20px; } }



/* BUILD ATTRIBUTES */
.attr-build-table-wrap { grid-column:1/-1; overflow-x:auto; border:1px solid var(--border); border-radius:12px; background:rgba(255,255,255,0.02); }
.attr-build-table { width:100%; min-width:760px; border-collapse:collapse; font-size:12px; }
.attr-build-table th { text-align:left; color:var(--text-2); font-size:10px; letter-spacing:1.5px; text-transform:uppercase; padding:10px; border-bottom:1px solid var(--border); }
.attr-build-table td { padding:10px; border-bottom:1px solid rgba(255,255,255,0.04); vertical-align:top; }
.attr-build-table tr:last-child td { border-bottom:none; }
.attr-target { color:var(--green); font-size:18px; font-weight:900; }
.attr-priority { display:inline-block; padding:3px 8px; border-radius:999px; background:var(--green-dim); color:var(--green); border:1px solid rgba(0,255,115,.25); font-size:10px; font-weight:900; letter-spacing:1px; }
.attr-phase-grid { grid-column:1/-1; display:grid; grid-template-columns:repeat(auto-fit,minmax(220px,1fr)); gap:10px; }
.attr-phase { background:rgba(255,255,255,0.025); border:1px solid var(--border); border-radius:12px; padding:13px; }
.attr-phase-title { color:var(--green); font-size:12px; font-weight:900; letter-spacing:1.5px; text-transform:uppercase; margin-bottom:8px; }
.attr-phase p { color:var(--text-2); font-size:12px; line-height:1.5; }
.build-explain { grid-column:1/-1; background:rgba(0,255,115,0.04); border:1px solid var(--green-dim); border-radius:12px; padding:14px; color:var(--text-2); font-size:13px; line-height:1.6; }
.build-explain strong { color:var(--green); }
/* BUILD SIMULATOR */
.build-result-grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(280px, 1fr)); gap:12px; width:100%; }
.build-result-grid .section-title { grid-column:1/-1; margin-top:18px; }
.build-card { background:rgba(0,255,115,0.05); border:1px solid var(--border); border-radius:12px; padding:16px; min-height:150px; overflow:hidden; }
.build-card.primary { border-color:rgba(0,255,115,0.45); background:rgba(0,255,115,0.08); }
.build-card .style-card-head { align-items:center; }
.build-card .style-card-title { font-size:16px; line-height:1.2; overflow-wrap:anywhere; }
.build-card .style-card-code { font-size:9px; line-height:1.35; }
.build-card-desc { color:var(--text-2); font-size:12px; margin-top:10px; line-height:1.5; }
.build-why { color:var(--green); font-size:12px; line-height:1.55; margin-top:12px; }
.build-note { color:var(--text-2); font-size:13px; line-height:1.55; }
@media (max-width: 640px) { .build-result-grid { grid-template-columns:1fr; } .build-card { min-height:auto; } }

/* RESPONSIVE HARDENING */
html, body { max-width: 100%; }
.header-inner, .container, .club-card, .period-filter { width: 100%; }
.period-filter { flex-wrap: wrap; align-items: center; }
.tabs { flex-wrap: wrap; border-radius: 14px; scrollbar-width: thin; }
.modal-content, .player-detail { max-width: 100%; overflow-x: hidden; }

@media (max-width: 1024px) {
  .container { padding: 0 12px 32px; }
  .club-card { padding: 0 12px; }
  .stats-grid, .circles-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .compare-grid, .analytics-grid, .heatmap-wrap { grid-template-columns: 1fr; }
  .chart-box.wide { grid-column: span 1; }
  .compare-bar-row { grid-template-columns: 52px 1fr 72px 1fr 52px; gap: 6px; }
  .modal-box { max-width: calc(100vw - 20px); padding: 18px; }
  .field { width: min(100%, 520px); height: 560px; }
}

@media (max-width: 640px) {
  .header { padding: 12px; }
  .header-inner { align-items: stretch; flex-direction: column; gap: 12px; }
  .header-inner > div:last-child { width: 100%; }
  .btn-sync { justify-content: center; }
  .tabs { margin: 12px; padding: 8px; gap: 6px; }
  .tab { flex: 1 1 calc(50% - 6px); text-align: center; padding: 9px 8px; font-size: 10px; }
  .period-filter { padding: 0 12px; gap: 6px; margin-bottom: 12px; }
  .period { flex: 1 1 calc(50% - 6px); text-align: center; padding: 8px 8px; font-size: 10px; }
  .player-scope-filter .period { flex-basis: 100%; }
  .stats-grid, .circles-grid, .players-grid, .detail-grid, .analytics-cards { grid-template-columns: 1fr 1fr; gap: 8px; }
  .players-grid { grid-template-columns: 1fr; }
  .stat-card { padding: 16px 10px; border-radius: 10px; }
  .stat-value { font-size: 25px; }
  .club-info { padding: 14px; border-radius: 12px; }
  .club-name { font-size: 18px; }
  .match-card, .opp-row, .mvp-card { align-items: flex-start; flex-direction: column; gap: 10px; }
  .opp-stats, .mvp-stats { width: 100%; justify-content: space-between; }
  .field { height: 500px; max-width: 100%; }
  .player-circle { width: 42px; height: 42px; font-size: 12px; }
  .player-circle-name { max-width: 86px; white-space: normal; line-height: 1.15; }
  .agenda-form { grid-template-columns: 1fr !important; }
  .agenda-form input, .agenda-form select, .agenda-form textarea, .agenda-form .full { grid-column: span 1 !important; }
  .agenda-row { grid-template-columns: 72px 1fr; }
  .agenda-row .btn-mini { width: 100%; }
  .history-table { font-size: 10px; min-width: 780px; }
  .player-detail { overflow-x: hidden; }
  .history-table { display: table; }
  .modal-box { max-height: 92vh; border-radius: 10px; }
  .analytics-hero, .heatmap-wrap { grid-template-columns: 1fr; }
  .analytics-score { width: 86px; height: 86px; }
  .chart-box { height: 230px; min-height: 230px; max-height: 230px; }
  .chart-box canvas { height: 180px !important; max-height: 180px !important; }
  .chart-box.wide { height: 300px; min-height: 300px; max-height: 300px; }
  .chart-box.wide canvas { height: 250px !important; max-height: 250px !important; }
}

@media (max-width: 640px) {
  .compact-match-table {
    min-width: 0 !important;
    width: 100% !important;
    font-size: 10px !important;
    table-layout: fixed;
  }
  .compact-match-table th,
  .compact-match-table td {
    padding: 5px 2px;
  }
  .compact-match-table th:nth-child(1),
  .compact-match-table td:nth-child(1) { width: 20px; }
  .compact-match-table th:nth-child(2),
  .compact-match-table td:nth-child(2) {
    width: auto;
    min-width: 0;
  }
  .compact-match-table th:nth-child(3),
  .compact-match-table td:nth-child(3) { width: 28px; }
  .compact-match-table th:nth-child(4),
  .compact-match-table td:nth-child(4),
  .compact-match-table th:nth-child(5),
  .compact-match-table td:nth-child(5),
  .compact-match-table th:nth-child(6),
  .compact-match-table td:nth-child(6),
  .compact-match-table th:nth-child(7),
  .compact-match-table td:nth-child(7) {
    width: 26px;
    text-align: center;
  }
  .compact-match-table td:nth-child(2) strong {
    font-size: 11px;
  }
  .compact-match-table .compact-rating {
    font-size: 15px;
  }
  .compact-match-table .compact-count {
    font-size: 13px;
  }
}


/* JERSEY FORMATION FIELD */
.field {
  background:
    repeating-linear-gradient(90deg, rgba(255,255,255,0.035) 0 1px, transparent 1px 14.285%),
    repeating-linear-gradient(0deg, rgba(255,255,255,0.025) 0 1px, transparent 1px 11%),
    linear-gradient(180deg, #009d22 0%, #00891d 49%, #007918 50%, #008d1e 100%);
  border: 4px solid rgba(255,255,255,0.9);
  border-radius: 4px;
  height: 720px;
  max-width: 560px;
  box-shadow: 0 0 30px rgba(0,255,115,0.22);
}
.field::before, .field::after {
  border-color: rgba(255,255,255,0.88);
  border-width: 3px;
  width: 52%;
}
.field::before {
  top: 0;
  height: 118px;
  border-radius: 0 0 4px 4px;
}
.field::after {
  bottom: 0;
  height: 118px;
  border-radius: 4px 4px 0 0;
}
.field-line {
  height: 3px;
  background: rgba(255,255,255,0.88);
}
.field-circle {
  width: 124px;
  height: 124px;
  border: 3px solid rgba(255,255,255,0.88);
}
.field-spot {
  position: absolute;
  left: 50%;
  width: 9px;
  height: 9px;
  transform: translateX(-50%);
  border-radius: 50%;
  background: rgba(255,255,255,0.9);
}
.field-spot.top { top: 135px; }
.field-spot.bottom { bottom: 135px; }
.player-on-field {
  width: 112px;
  transform: translate(-50%, -50%);
}
.player-jersey {
  width: 58px;
  height: 62px;
  margin: 0 auto;
  position: relative;
  background: #f6fff8;
  color: #dd1633;
  clip-path: polygon(28% 0, 72% 0, 92% 18%, 100% 39%, 82% 48%, 76% 35%, 76% 100%, 24% 100%, 24% 35%, 18% 48%, 0 39%, 8% 18%);
  filter: drop-shadow(0 3px 4px rgba(0,0,0,0.35));
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 26px;
  font-weight: 900;
  line-height: 1;
}
.player-jersey::before {
  content: '';
  position: absolute;
  top: 0;
  left: 36%;
  width: 28%;
  height: 10px;
  border: 3px solid #dd1633;
  border-top: none;
  border-radius: 0 0 12px 12px;
}
.player-jersey.gk {
  background: #ffd233;
  color: #111;
}
.player-jersey.gk::before { border-color: #111; }
.player-circle { display: none; }
.player-circle-name {
  display: block;
  min-width: 92px;
  max-width: 112px;
  margin: 3px auto 0;
  padding: 2px 8px;
  background: rgba(0, 42, 20, 0.86);
  border-radius: 999px;
  color: #fff;
  font-size: 9px;
  font-weight: 800;
  line-height: 1.15;
  text-align: center;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  box-shadow: 0 2px 8px rgba(0,0,0,0.24);
}
.player-role-label {
  color: rgba(255,255,255,0.86);
  font-size: 8px;
  font-weight: 900;
  letter-spacing: 1px;
  text-align: center;
  margin-top: 1px;
}
.player-rating-label {
  color: #eaffef;
  font-size: 10px;
  font-weight: 900;
  text-align: center;
  text-shadow: 0 1px 5px rgba(0,0,0,0.55);
  margin-top: 1px;
}
@media (max-width: 640px) {
  .field { height: 620px; }
  .player-on-field { width: 92px; }
  .player-jersey { width: 46px; height: 50px; font-size: 21px; }
  .player-circle-name { min-width: 76px; max-width: 92px; font-size: 8px; padding: 2px 6px; }
  .player-rating-label { font-size: 9px; }
}


/* FORMATION VISUAL POLISH */
.formation-wrapper {
  overflow: visible;
}
.field {
  height: 780px;
  max-width: 640px;
  aspect-ratio: 7 / 10;
}
.player-on-field {
  width: 126px;
  z-index: 3;
}
.player-jersey {
  width: 54px;
  height: 58px;
  font-size: 24px;
}
.player-circle-name {
  min-width: 104px;
  max-width: 124px;
  font-size: 9px;
  padding: 3px 8px;
}
.player-rating-label {
  font-size: 10px;
  line-height: 1.05;
}
.player-role-label {
  font-size: 8px;
  line-height: 1.05;
}
@media (max-width: 760px) {
  .field {
    height: 680px;
    max-width: 100%;
  }
  .player-on-field { width: 94px; }
  .player-jersey { width: 42px; height: 46px; font-size: 19px; }
  .player-circle-name { min-width: 78px; max-width: 94px; font-size: 8px; padding: 2px 5px; }
  .player-rating-label { font-size: 8px; }
  .player-role-label { font-size: 7px; }
}



/* RANKINGS */
.rankings-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
  gap: 14px;
}
.ranking-card {
  background:
    linear-gradient(145deg, rgba(0,255,115,0.08), rgba(0,0,0,0) 45%),
    var(--bg-card);
  border: 1px solid rgba(0,255,115,0.22);
  border-radius: 14px;
  padding: 16px;
  box-shadow: 0 0 22px rgba(0,255,115,0.04);
}
.ranking-title {
  color: var(--green);
  font-size: 12px;
  font-weight: 900;
  letter-spacing: 2px;
  text-transform: uppercase;
  margin-bottom: 12px;
  display: flex;
  align-items: center;
  gap: 8px;
}
.ranking-title-icon {
  width: 30px;
  height: 30px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  border-radius: 10px;
  background: rgba(0,255,115,0.12);
  border: 1px solid rgba(0,255,115,0.28);
  font-size: 16px;
}
.ranking-list { display: grid; gap: 8px; }
.ranking-row {
  display: grid;
  grid-template-columns: 38px 1fr auto;
  gap: 10px;
  align-items: center;
  padding: 10px;
  border: 1px solid rgba(255,255,255,0.07);
  border-radius: 10px;
  background: rgba(0,255,115,0.035);
  cursor: pointer;
  transition: transform .18s ease, border-color .18s ease, background .18s ease;
}
.ranking-row:hover { border-color: var(--green); background: rgba(0,255,115,0.09); transform: translateY(-1px); }
.ranking-pos {
  width: 34px;
  height: 34px;
  border-radius: 12px;
  display: flex;
  align-items: center;
  justify-content: center;
  background: var(--green-dim);
  color: var(--green);
  font-weight: 900;
  box-shadow: inset 0 0 0 1px rgba(0,255,115,0.16);
}
.ranking-pos.top1 { background: rgba(255,170,0,0.18); color: var(--yellow); }
.ranking-pos.top2 { background: rgba(255,255,255,0.12); color: #e6e6e6; }
.ranking-pos.top3 { background: rgba(205,127,50,0.18); color: #d59a5f; }
.ranking-name { font-weight: 900; overflow-wrap: anywhere; }
.ranking-meta { color: var(--text-2); font-size: 11px; margin-top: 2px; }
.ranking-value {
  color: var(--green);
  font-size: 24px;
  font-weight: 950;
  text-align: right;
  min-width: 58px;
  text-shadow: 0 0 12px rgba(0,255,115,0.35);
}
@media (max-width: 760px) {
  .rankings-grid { grid-template-columns: 1fr; }
  .ranking-card { padding: 12px; }
  .ranking-row { grid-template-columns: 34px 1fr auto; padding: 9px; }
  .ranking-value { font-size: 18px; min-width: 44px; }
}

/* FINAL LAYOUT FIXES */
.header-inner,
.tabs,
.period-filter,
.container {
  width: min(1400px, calc(100% - 32px));
  max-width: 1400px;
  margin-left: auto;
  margin-right: auto;
}
.club-card {
  max-width: 1400px;
  margin: 20px auto;
  padding-left: 16px;
  padding-right: 16px;
}
.tabs {
  margin-top: 20px;
  margin-bottom: 20px;
  padding-left: 10px;
  padding-right: 10px;
}
.period-filter {
  padding-left: 0;
  padding-right: 0;
}
.container {
  padding-left: 0;
  padding-right: 0;
}
.profile-user-row {
  grid-template-columns: minmax(180px,1.3fr) minmax(130px,.9fr) 90px 100px minmax(130px,auto) auto;
}
@media (max-width: 760px) {
  .header-inner,
  .tabs,
  .period-filter,
  .container {
    width: calc(100% - 20px);
  }
  .club-card { padding-left: 10px; padding-right: 10px; }
  .tabs { margin: 12px auto; }
  .period-filter { padding-left: 0; padding-right: 0; }
  .profile-user-row { grid-template-columns: 1fr; }
  .my-scout-self { grid-template-columns: 1fr !important; }
  .my-scout-profile-editor { grid-template-columns: 1fr !important; }
  .field { height: min(680px, 150vw); }
}


.owner-user-row {
  grid-template-columns: minmax(190px,1.3fr) minmax(160px,1fr) 130px 140px auto auto;
}
.owner-user-row select,
.owner-user-row button {
  min-height: 34px;
}
@media (max-width: 760px) {
  .owner-user-row {
    grid-template-columns: 1fr !important;
    gap: 8px;
  }
  .owner-user-row select,
  .owner-user-row button {
    width: 100%;
    min-height: 42px;
  }
  .owner-user-row .profile-name,
  .owner-user-row .profile-meta {
    overflow-wrap: anywhere;
  }
}
</style>
</head>
<body>

<div class="header">
  <div class="header-inner">
    <div class="logo">
      <div class="logo-icon">⚽</div>
      <div>
        <div class="logo-text">ClubScout <span>Pro</span></div>
        <div class="logo-sub">Scout inteligente para Clubs</div>
      </div>
    </div>
    <div style="display:flex;gap:8px;align-items:center;">
      <button id="syncButton" class="btn-sync" onclick="startSync()">↻ Sincronizar</button>
      <div id="authBox" class="auth-user-box"></div>
    </div>
  </div>
</div>

<div id="syncProgress" class="sync-progress">
  <div class="sync-title">🔄 Sincronizando dados do clube...</div>
  <div class="sync-step" id="syncStep">Iniciando...</div>
  <div class="sync-progress-bar">
    <div class="sync-progress-fill" id="syncFill"></div>
  </div>
  <div class="sync-log" id="syncLog"></div>
</div>

<div id="content"></div>

<div class="modal-bg" id="modal" onclick="if(event.target===this) closeModal()">
  <div class="modal-box">
    <button class="modal-close" onclick="closeModal()">×</button>
    <div class="modal-content" id="modalContent"></div>
  </div>
</div>

<script src="https://cdn.jsdelivr.net/npm/html2canvas@1.4.1/dist/html2canvas.min.js"></script>
<script>
let DATA = null;
let CURRENT_TAB = 'visao';
let CURRENT_PERIOD = 'todos';
let CURRENT_MATCH_TYPE = 'todos';
let CURRENT_MATCH_STATUS = 'todas';
let CURRENT_EDITION = 'todas';
// Inicio de cada edicao (acesso antecipado, horario de Brasilia). Partida antes do FC 26 conta como FC 25.
const FC_EDITIONS = [
  { key: 'fc25', label: 'FC 25', start: 0 },
  { key: 'fc26', label: 'FC 26', start: Date.UTC(2025, 8, 18, 23, 0) / 1000 },
  { key: 'fc27', label: 'FC 27', start: Date.UTC(2026, 8, 17, 23, 0) / 1000 },
];
let CONFRONTOS_SEARCH = '';
let PLAYER_PROFILES = {};
let COMPARE_A = null;
let COMPARE_POSITION = 'TODAS';
let COMPARE_B = null;
let RANK_POSITION = localStorage.getItem('scout_rank_position') || 'TODOS';
let RANK_METRIC = localStorage.getItem('scout_rank_metric_' + RANK_POSITION) || 'rating';
let AGENDA = [];
let TROPHIES = [];
let OPPONENT_SCOUTS = [];
let MARKET_ANALYSIS = null;
let CLUB_USERS = [];
let CLUB_USER_STATUS = [];
let OWNER_USERS = [];
let OWNER_CLUBS = [];
let AGENDA_EDIT_ID = null;
let IDEAL_FORMATION = '3-5-2';
let IDEAL_MODE = localStorage.getItem('scout_ideal_mode') || 'auto';
let MANUAL_LINEUPS = {};
const MIN_RANKING_GAMES = 10;
const MIN_IDEAL_GAMES = 3;
let AUTH_TOKEN = localStorage.getItem('scout_auth_token') || '';
let AUTH_USER = (() => {
  try { return JSON.parse(localStorage.getItem('scout_auth_user') || 'null'); }
  catch (e) { return null; }
})();

function isLoggedIn() { return !!AUTH_TOKEN && !!AUTH_USER; }
function isAdmin() { return !!AUTH_USER && String(AUTH_USER.cargo || '').trim().toLowerCase() === 'admin'; }
function isOwnerAdmin() {
  const usuario = String(AUTH_USER?.usuario || '').trim().toLowerCase();
  return isAdmin() && ['sennasant33', 'sennasant'].includes(usuario);
}

function authHeaders(extra = {}) {
  const headers = {...extra};
  if (AUTH_TOKEN) headers['Authorization'] = 'Bearer ' + AUTH_TOKEN;
  return headers;
}

async function authFetch(url, opts = {}) {
  const options = {...opts};
  options.headers = authHeaders(options.headers || {});
  const r = await fetch(url, options);
  if (r.status === 401 || r.status === 403) {
    if (r.status === 401) logout(false);
  }
  return r;
}

function updateAuthHeader() {
  const box = document.getElementById('authBox');
  const syncBtn = document.getElementById('syncButton');
  if (syncBtn) syncBtn.style.display = isAdmin() ? 'flex' : 'none';
  if (!box) return;
  if (!isLoggedIn()) {
    box.innerHTML = '';
    return;
  }
  box.innerHTML = `<div class="auth-user-pill">${AUTH_USER.nome || AUTH_USER.usuario} &middot; <span class="auth-role">${AUTH_USER.cargo}</span></div><button class="btn-mini" onclick="logout()">Sair</button>`;
}

function showAuthMessage(msg, type = 'error') {
  const el = document.getElementById('authError');
  if (!el) return;
  el.textContent = msg || (type === 'success' ? 'Tudo certo' : 'Erro de autenticação');
  el.classList.toggle('success', type === 'success');
  el.style.display = 'block';
}

function showAuthError(msg) {
  showAuthMessage(msg, 'error');
}

function renderAuth(mode = 'login') {
  updateAuthHeader();
  const c = document.getElementById('content');
  if (!c) return;
  const isRegister = mode === 'register';
  const isReset = mode === 'reset';
  if (!isAdmin() && ['jogadores','comparar','cadastro','alertas','config','owner-users','owner-clubs'].includes(CURRENT_TAB)) CURRENT_TAB = 'visao';
  const title = isRegister ? 'Criar Conta' : isReset ? 'Redefinir Acesso' : 'Entrar no ClubScout Pro';
  const help = isRegister
    ? 'Crie sua conta como jogador. O admin do clube libera ou bloqueia seu login depois.'
    : isReset
      ? 'Informe seu usu&aacute;rio, clube atual e uma nova senha. N&atilde;o precisa da senha antiga.'
      : 'Use seu usu&aacute;rio, senha e nome do clube exatamente como aparece no Pro Clubs.';
  c.innerHTML = `
    <div class="auth-shell">
      <div class="auth-card">
        <h1>${title}</h1>
        <p>${help}</p>
        <form onsubmit="${isRegister ? 'submitRegister(event)' : isReset ? 'submitResetAccess(event)' : 'submitLogin(event)'}">
          ${isRegister ? `<div class="auth-field"><label>Nome</label><input id="authNome" autocomplete="name" required></div>` : ''}
          <div class="auth-field"><label>Usu&aacute;rio / ID FIFA</label><input id="authUsuario" autocomplete="username" required><div style="color:var(--text-2);font-size:11px;line-height:1.4;">Use o mesmo ID/nome do jogador no FIFA/EA FC, igual aparece no Pro Clubs. &Eacute; assim que o Meu Scout encontra suas estat&iacute;sticas.</div></div>
          ${!isReset ? `<div class="auth-field"><label>Senha</label><input id="authSenha" type="password" autocomplete="${isRegister ? 'new-password' : 'current-password'}" required></div>` : ''}
          ${isReset ? `<div class="auth-field"><label>Nova senha</label><input id="authNovaSenha" type="password" autocomplete="new-password" placeholder="M&iacute;nimo 6 caracteres" required></div>` : ''}
          <div class="auth-field"><label>${isReset ? 'Clube atual' : 'Nome do Clube'}</label><input id="authClube" placeholder="Nome do clube igual ao Pro Clubs" required><div style="color:var(--text-2);font-size:11px;line-height:1.4;">Digite o nome do clube como est&aacute; no EA FC Pro Clubs, incluindo acentos e espa&ccedil;os quando houver.</div></div>
          <div class="auth-actions">
            <button class="btn-primary" type="submit">${isRegister ? 'Criar Conta' : isReset ? 'Redefinir senha' : 'Entrar'}</button>
            <button class="auth-link" type="button" onclick="renderAuth('${isRegister || isReset ? 'login' : 'register'}')">${isRegister || isReset ? 'J&aacute; tenho conta' : 'Criar conta'}</button>
            ${!isRegister && !isReset ? `<button class="auth-link" type="button" onclick="renderAuth('reset')">Esqueci minha senha</button>` : ''}
          </div>
          <div id="authError" class="auth-error"></div>
        </form>
      </div>
    </div>`;
}


async function submitLogin(ev) {
  ev.preventDefault();
  try {
    const body = {
      usuario: document.getElementById('authUsuario').value.trim(),
      senha: document.getElementById('authSenha').value,
      clube: document.getElementById('authClube').value.trim(),
    };
    const r = await fetch('/api/auth/login', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || data.message || 'Login inválido');
    AUTH_TOKEN = data.access_token;
    AUTH_USER = data.user;
    localStorage.setItem('scout_auth_token', AUTH_TOKEN);
    localStorage.setItem('scout_auth_user', JSON.stringify(AUTH_USER));
    updateAuthHeader();
    await loadData();
  } catch (e) {
    showAuthError(e.message);
  }
}

async function submitRegister(ev) {
  ev.preventDefault();
  const btn = ev.submitter || ev.target.querySelector('button[type="submit"]');
  const oldText = btn ? btn.textContent : '';
  if (btn) {
    btn.disabled = true;
    btn.textContent = 'CRIANDO...';
  }

  try {
    const body = {
      nome: document.getElementById('authNome').value.trim(),
      usuario: document.getElementById('authUsuario').value.trim(),
      senha: document.getElementById('authSenha').value,
      clube: document.getElementById('authClube').value.trim(),
    };
    const r = await fetch('/api/auth/register', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || data.message || 'Erro ao criar conta');

    showAuthMessage('Conta criada. Aguarde o admin liberar seu login.', 'success');
    setTimeout(() => {
      renderAuth('login');
      setTimeout(() => {
        const userInput = document.getElementById('authUsuario');
        const clubInput = document.getElementById('authClube');
        if (userInput) userInput.value = body.usuario;
        if (clubInput) clubInput.value = body.clube;
        showAuthMessage('Conta criada. Aguarde o admin liberar seu login.', 'success');
      }, 60);
    }, 900);
  } catch (e) {
    if (btn) {
      btn.disabled = false;
      btn.textContent = oldText;
    }
    showAuthError(e.message);
  }
}

async function submitResetAccess(ev) {
  ev.preventDefault();
  const btn = ev.submitter || ev.target.querySelector('button[type="submit"]');
  const oldText = btn ? btn.textContent : '';
  if (btn) { btn.disabled = true; btn.textContent = 'SALVANDO...'; }
  try {
    const body = {
      usuario: document.getElementById('authUsuario').value.trim(),
      nova_senha: document.getElementById('authNovaSenha').value,
      clube: document.getElementById('authClube').value.trim(),
    };
    const r = await fetch('/api/auth/reset', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || data.message || 'Erro ao redefinir acesso');
    showAuthMessage('Senha atualizada. Volte para o login.', 'success');
    setTimeout(() => {
      renderAuth('login');
      setTimeout(() => {
        const userInput = document.getElementById('authUsuario');
        const clubInput = document.getElementById('authClube');
        if (userInput) userInput.value = body.usuario;
        if (clubInput) clubInput.value = body.clube;
      }, 60);
    }, 1000);
  } catch (e) {
    showAuthError(e.message);
    if (btn) { btn.disabled = false; btn.textContent = oldText; }
  }
}


function logout(render = true) {
  AUTH_TOKEN = '';
  AUTH_USER = null;
  DATA = null;
  localStorage.removeItem('scout_auth_token');
  localStorage.removeItem('scout_auth_user');
  updateAuthHeader();
  if (render) renderAuth('login');
}

async function initAuth() {
  updateAuthHeader();
  if (!AUTH_TOKEN) {
    renderAuth('login');
    return;
  }
  try {
    const r = await authFetch('/api/auth/me');
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Sessão expirada');
    AUTH_USER = data.user;
    localStorage.setItem('scout_auth_user', JSON.stringify(AUTH_USER));
    updateAuthHeader();
    await loadData();
  } catch (e) {
    logout(false);
    renderAuth('login');
  }
}

const PLAYSTYLE_CATALOG = [
  {name:'Chute colocado', code:'Finesse Shot', group:'Finalização', desc:'Chutes colocados com curva e precisão.'},
  {name:'Cavadinha', code:'Chip Shot', group:'Finalização', desc:'Cavadinhas e finalizações por cobertura mais eficientes.'},
  {name:'Superchute', code:'Power Shot', group:'Finalização', desc:'Chutes fortes de média/longa distância com mais potência.'},
  {name:'Bola parada', code:'Dead Ball', group:'Finalização', desc:'Faltas, escanteios e bolas paradas com mais curva e precisão.'},
  {name:'Cabeceio preciso', code:'Precision Header', group:'Finalização', desc:'Cabeceios ofensivos mais precisos e fortes.'},
  {name:'Acrobático', code:'Acrobatic', group:'Finalização', desc:'Voleios, bicicletas e ações acrobáticas.'},
  {name:'Chute rasteiro', code:'Low Driven Shot', group:'Finalização', desc:'Chutes rasteiros com velocidade e precisão.'},
  {name:'Vanguarda', code:'Gamechanger', group:'Finalização', desc:'Finalizações criativas e imprevisíveis em momentos decisivos.'},
  {name:'Passe incisivo', code:'Incisive Pass', group:'Passe', desc:'Enfiadas e passes que quebram linhas.'},
  {name:'Passe forte', code:'Pinged Pass', group:'Passe', desc:'Passes rasteiros fortes com velocidade e controle.'},
  {name:'Passe longo', code:'Long Ball Pass', group:'Passe', desc:'Lançamentos longos mais precisos.'},
  {name:'Tiki Taka', code:'Tiki Taka', group:'Passe', desc:'Passes curtos de primeira e combinações rápidas.'},
  {name:'Cruzamento preciso', code:'Whipped Pass', group:'Passe', desc:'Cruzamentos com curva, velocidade e perigo.'},
  {name:'Criativo', code:'Inventive', group:'Passe', desc:'Passes criativos, imprevisíveis e combinações não convencionais.'},
  {name:'Cercar', code:'Jockey', group:'Defesa', desc:'Jockey lateral e marcação em jockey mais eficiente.'},
  {name:'Barreira', code:'Block', group:'Defesa', desc:'Bloqueios defensivos mais eficazes.'},
  {name:'Interceptação', code:'Intercept', group:'Defesa', desc:'Interceptações e cortes de passe melhores.'},
  {name:'Antecipação', code:'Anticipate', group:'Defesa', desc:'Botes em pé e antecipações mais limpos.'},
  {name:'Carrinho', code:'Slide Tackle', group:'Defesa', desc:'Carrinhos com maior alcance e precisão.'},
  {name:'Força aérea', code:'Aerial Fortress', group:'Defesa', desc:'Domínio de disputas aéreas ofensivas e defensivas.'},
  {name:'Condução ágil', code:'Technical', group:'Controle de bola', desc:'Condução técnica e dribles controlados.'},
  {name:'Veloz', code:'Rapid', group:'Controle de bola', desc:'Corridas em velocidade com a bola.'},
  {name:'Domínio', code:'First Touch', group:'Controle de bola', desc:'Primeiro toque orientado e domínio sob pressão.'},
  {name:'Ilusionista', code:'Trickster', group:'Controle de bola', desc:'Dribles especiais e movimentos de habilidade.'},
  {name:'Cabeça fria', code:'Press Proven', group:'Controle de bola', desc:'Protege a bola melhor sob pressão.'},
  {name:'Impulso', code:'Quick Step', group:'Físico', desc:'Explosão nos primeiros metros.'},
  {name:'Incansável', code:'Relentless', group:'Físico', desc:'Fôlego, recomposição e pressão por mais tempo.'},
  {name:'Lateral longo', code:'Long Throw', group:'Físico', desc:'Laterais longos para área ou profundidade.'},
  {name:'Xerife', code:'Bruiser', group:'Físico', desc:'Duelos físicos e disputas de corpo mais fortes.'},
  {name:'Arremesso longo', code:'Far Throw', group:'Goleiro', desc:'Reposição longa com as mãos.'},
  {name:'Defesa com os pés', code:'Footwork', group:'Goleiro', desc:'Defesas com os pés e ajustes curtos.'},
  {name:'Saída aérea', code:'Cross Claimer', group:'Goleiro', desc:'Saídas em cruzamentos.'},
  {name:'Saída mano a mano', code:'Rush Out', group:'Goleiro', desc:'Saídas rápidas do gol para abafar.'},
  {name:'Joga luva', code:'Far Reach', group:'Goleiro', desc:'Alcance em defesas no canto.'},
  {name:'Espalma', code:'Deflector', group:'Goleiro', desc:'Espalmadas para zonas mais seguras.'},
];
const ARCHETYPE_CATALOG = [
  {name:'Capitã', code:'Finisher', group:'Atacantes', desc:'Atacante de decisão: posicionamento, chute e frieza para transformar chance em gol.'},
  {name:'Alvo', code:'Target', group:'Atacantes', desc:'Atacante de referência: pivô, jogo aéreo, proteção e presença na área.'},
  {name:'Bruxo', code:'Magician', group:'Atacantes', desc:'Atacante criativo: mobilidade, improviso, último passe e finalização diferente.'},
  {name:'Cérebro', code:'Creator', group:'Meio-campistas', desc:'Criador de chances: visão, passe incisivo, assistência e jogo entre linhas.'},
  {name:'Maestro', code:'Maestro', group:'Meio-campistas', desc:'Controlador de ritmo: passe curto, circulação, pausa e organização.'},
  {name:'Compasso', code:'Recycler', group:'Meio-campistas', desc:'Meio-campista de equilíbrio: recupera, protege e recoloca a bola em jogo com segurança.'},
  {name:'Gatilho', code:'Spark', group:'Meio-campistas', desc:'Jogador explosivo: aceleração, drible, 1x1 e desequilíbrio pelo lado.'},
  {name:'Chefia', code:'Boss', group:'Defensores', desc:'Líder defensivo: organiza a linha, ganha duelos, protege a área e domina pelo alto.'},
  {name:'Comandante', code:'Marauder', group:'Defensores', desc:'Defensor dominante: impõe presença, pressiona, vence contatos e sustenta a linha.'},
  {name:'Ambivalente', code:'Progressor', group:'Defensores', desc:'Defensor versátil: antecipa, conduz, progride a saída e ajuda na construção.'},
  {name:'Motorzinho', code:'Engine', group:'Defensores', desc:'Defensor de energia: cobertura, ritmo, combate e presença em várias zonas.'},
  {name:'Muralha', code:'Shot Stopper', group:'Goleiros', desc:'Goleiro de reflexo: foco em defesa de chutes, alcance e segurança na meta.'},
  {name:'GL-Linha', code:'Sweeper Keeper', group:'Goleiros', desc:'Goleiro-líbero: sai do gol, cobre profundidade e inicia jogadas.'},
];
function isQuitMatch(m) {
  if (String((m && m.match_type) || '').toLowerCase() !== 'amistoso') return false;
  // EA marca quando a partida foi decidida por abandono (alguem saiu antes do fim)
  if (m && Number(m.winner_by_dnf || 0) > 0) return true;
  const players = (m && m.players_ratings) ? m.players_ratings : [];
  if (!players.length) return false;
  const rated = players
    .map(p => Number(p.rating || 0))
    .filter(v => Number.isFinite(v) && v > 0);
  if (rated.length < 3) return false;
  const avg = rated.reduce((a, b) => a + b, 0) / rated.length;
  const belowSix = rated.filter(v => v < 6).length;
  const lowOrFlat = rated.filter(v => v <= 6.1).length;
  const mostlyLow = (belowSix / rated.length) >= 0.55 || (lowOrFlat / rated.length) >= 0.75;
  const almostAllFlat = avg <= 6.15 && lowOrFlat >= Math.max(3, Math.ceil(rated.length * 0.7));
  const lowActivity = players.reduce((sum, p) => {
    return sum + Number(p.goals || 0) + Number(p.assists || 0) + Number(p.shots || 0) + Number(p.tackles_made || 0) + Number(p.saves || 0);
  }, 0) <= Math.max(2, rated.length * 0.35);
  return mostlyLow || almostAllFlat || (avg <= 6.05 && lowActivity);
}

function isIgnoredMatch(m) {
  if (!m) return false;
  if (m.ignored === true || m.is_ignored === true || m.desconsiderada === true) return true;
  const status = String(m.manual_status || m.status_manual || '').trim().toLowerCase();
  return ['desconsiderada', 'desconsiderado', 'ignorada', 'ignorado', 'invalidada', 'invalidado'].includes(status);
}

function filterByMatchStatus(matches) {
  const all = matches || [];
  if (CURRENT_MATCH_STATUS === 'desconsideradas') return all.filter(isIgnoredMatch);
  const considered = all.filter(m => !isIgnoredMatch(m));
  if (CURRENT_MATCH_STATUS === 'quitadas') return considered.filter(isQuitMatch);
  if (CURRENT_MATCH_STATUS === 'todas') return considered;
  return considered.filter(m => !isQuitMatch(m));
}

function matchEditionKey(m) {
  const ts = Number((m && (m.timestamp || m.match_timestamp)) || 0);
  if (!ts) return '';
  let key = FC_EDITIONS[0].key;
  FC_EDITIONS.forEach(ed => { if (ts >= ed.start) key = ed.key; });
  return key;
}

function availableEditions() {
  const present = new Set(((DATA && DATA.matches) || []).map(matchEditionKey).filter(Boolean));
  return FC_EDITIONS.filter(ed => present.has(ed.key));
}

function setEdition(e, ev) {
  CURRENT_EDITION = e;
  render();
}

function applyMatchFilters(matches, opts = {}) {
  const includeType = opts.includeType !== false;
  const includeEdition = opts.includeEdition !== false;
  const includeStatus = opts.includeStatus !== false;
  const includePeriod = opts.includePeriod !== false;
  const matchTs = (m) => Number((m && (m.timestamp || m.match_timestamp)) || 0);
  let all = [...(matches || [])].sort((a,b) => matchTs(b) - matchTs(a));
  if (includeEdition && CURRENT_EDITION !== 'todas') {
    all = all.filter(m => matchEditionKey(m) === CURRENT_EDITION);
  }
  if (includeType && CURRENT_MATCH_TYPE !== 'todos') {
    all = all.filter(m => String(m.match_type || '').toLowerCase() === CURRENT_MATCH_TYPE);
  }
  if (includeStatus) all = filterByMatchStatus(all);
  if (!includePeriod || CURRENT_PERIOD === 'todos') return all;
  const ultMatch = String(CURRENT_PERIOD || '').match(/^ult(\d+)$/);
  if (ultMatch) return all.slice(0, Number(ultMatch[1] || 0));
  const now = Math.floor(Date.now() / 1000);
  if (CURRENT_PERIOD === 'semana') {
    const cutoff = now - 7 * 86400;
    return all.filter(m => matchTs(m) >= cutoff);
  }
  const chosenMonth = String(CURRENT_PERIOD || '').match(/^mes:(\d{4})-(\d{2})$/);
  if (CURRENT_PERIOD === 'mes' || chosenMonth) {
    const nowDate = new Date();
    const currentYear = chosenMonth ? Number(chosenMonth[1]) : nowDate.getFullYear();
    const currentMonth = chosenMonth ? Number(chosenMonth[2]) - 1 : nowDate.getMonth();
    return all.filter(m => {
      const ts = matchTs(m);
      if (!ts) return false;
      const d = new Date(ts * 1000);
      return d.getFullYear() === currentYear && d.getMonth() === currentMonth;
    });
  }
  return all;
}

function filteredMatches() {
  return applyMatchFilters((DATA && DATA.matches) ? DATA.matches : []);
}

function playerStatMatches() {
  return applyMatchFilters((DATA && DATA.matches) ? DATA.matches : []);
}

function matchTypeLabelText() {
  return {
    todos: 'todas as partidas',
    liga: 'liga',
    copa: 'copa',
    amistoso: 'amistosos'
  }[CURRENT_MATCH_TYPE] || 'tipo atual';
}

function periodLabelText() {
  const raw = String(CURRENT_PERIOD || 'todos');
  const ultMatch = raw.match(/^ult(\d+)$/);
  if (ultMatch) return `&uacute;ltimas ${ultMatch[1]} partidas`;
  const monthMatch = raw.match(/^mes:(\d{4})-(\d{2})$/);
  if (monthMatch) return monthLabelFromKey(`${monthMatch[1]}-${monthMatch[2]}`);
  return {
    todos: 'todo o hist&oacute;rico salvo',
    semana: '&uacute;ltimos 7 dias',
    mes: 'm&ecirc;s atual'
  }[raw] || 'per&iacute;odo atual';
}

function monthLabelFromKey(key) {
  const match = String(key || '').match(/^(\d{4})-(\d{2})$/);
  if (!match) return 'm&ecirc;s selecionado';
  const date = new Date(Number(match[1]), Number(match[2]) - 1, 1);
  return date.toLocaleDateString('pt-BR', {month:'long', year:'numeric'});
}

function availableHistoryMonths() {
  const months = new Set();
  ((DATA && DATA.matches) || []).forEach(m => {
    const ts = Number(m && (m.timestamp || m.match_timestamp));
    if (!Number.isFinite(ts) || ts <= 0) return;
    const d = new Date(ts * 1000);
    months.add(`${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}`);
  });
  return [...months].sort((a, b) => b.localeCompare(a));
}

function statusLabelText() {
  return {
    todas: 'todas',
    validas: 'v&aacute;lidas',
    quitadas: 'quitadas'
  }[CURRENT_MATCH_STATUS] || 'status atual';
}

function activeScopeLabel() {
  return `${matchTypeLabelText()} &middot; ${periodLabelText()} &middot; ${statusLabelText()}`;
}

function matchDateTimeBRFromTimestamp(timestamp) {
  const ts = Number(timestamp || 0);
  if (!Number.isFinite(ts) || ts <= 0) return {date: '', time: '', full: ''};
  const d = new Date((ts - 3 * 60 * 60) * 1000);
  const pad = n => String(n).padStart(2, '0');
  const date = `${pad(d.getUTCDate())}/${pad(d.getUTCMonth() + 1)}/${d.getUTCFullYear()}`;
  const time = `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}`;
  return {date, time, full: `${date} ${time}`};
}

function matchDisplayDate(m) {
  return matchDateTimeBRFromTimestamp(m && m.timestamp).date || (m && (m.date || m.match_date)) || '-';
}

function matchDisplayTime(m) {
  return matchDateTimeBRFromTimestamp(m && m.timestamp).time || (m && (m.time || m.match_time)) || '--:--';
}

const PRE_ASSIST_KEYS_JS = ['pre_assists','preAssists','preassists','secondary_assists','secondaryAssists','hockey_assists','hockeyAssists'];
const KEY_PASS_KEYS_JS = ['key_passes','keyPasses','keypasses','chances_created','chancesCreated','chance_created','chanceCreated'];

function statAny(obj, keys) {
  if (!obj) return 0;
  for (const k of keys) {
    const value = obj[k];
    if (value !== undefined && value !== null && value !== '') return Number(value) || 0;
  }
  if (obj.data && typeof obj.data === 'object') return statAny(obj.data, keys);
  return 0;
}

function formatCompactNum(value) {
  const n = Number(value || 0);
  if (!Number.isFinite(n)) return '0';
  return n.toFixed(2).replace(/\.00$/, '').replace(/0$/, '').replace(/\.$/, '');
}

function participationPerGame(player) {
  const games = Number(player?.games || player?.club_games || 0);
  if (!games) return '0';
  if (player?.goal_involvements_per_game !== undefined && player?.goal_involvements_per_game !== null && player?.goal_involvements_per_game !== '') {
    return formatCompactNum(player.goal_involvements_per_game);
  }
  return formatCompactNum((Number(player?.goals || 0) + Number(player?.assists || 0)) / games);
}

function togglePeriodMenu(ev) {
  if (ev) ev.stopPropagation();
  const wrap = ev && ev.currentTarget ? ev.currentTarget.closest('.period-dropdown') : null;
  document.querySelectorAll('.period-dropdown').forEach(el => { if (el !== wrap) el.classList.remove('open'); });
  if (wrap) wrap.classList.toggle('open');
}

document.addEventListener('click', e => {
  if (!e.target.closest('.period-dropdown')) document.querySelectorAll('.period-dropdown').forEach(el => el.classList.remove('open'));
});

function setPeriod(p, ev) {
  CURRENT_PERIOD = p;
  document.querySelectorAll('.period').forEach(el => el.classList.remove('active'));
  document.querySelectorAll('.period-dropdown').forEach(el => el.classList.remove('open'));
  if (ev && ev.target) ev.target.classList.add('active');
  if (!isAdmin()) {
    document.querySelectorAll('.tab').forEach(el => {
      if (['JOGADORES','COMPARAR','CADASTRO','ALERTAS','CONFIG','USUÁRIOS','USUARIOS'].includes((el.textContent || '').trim())) el.remove();
    });
  }
  render();
}


function setMatchType(t, ev) {
  CURRENT_MATCH_TYPE = t;
  document.querySelectorAll('.matchtype').forEach(el => el.classList.remove('active'));
  if (ev && ev.target) ev.target.classList.add('active');
  if (!isAdmin()) {
    document.querySelectorAll('.tab').forEach(el => {
      if (['JOGADORES','COMPARAR','CADASTRO','ALERTAS','CONFIG','USUÁRIOS','USUARIOS'].includes((el.textContent || '').trim())) el.remove();
    });
  }
  renderTab();
}

function setMatchStatus(s, ev) {
  CURRENT_MATCH_STATUS = s;
  document.querySelectorAll('.matchstatus').forEach(el => el.classList.remove('active'));
  if (ev && ev.target) ev.target.classList.add('active');
  render();
}

function computePlayersForMatches(matches) {
  const byName = {};
  (DATA.players || []).forEach(p => {
    byName[p.name] = {
      ...p,
      favorite_position: p.position || '?',
      last_match_position: '',
      position_counts: {GK:0, DEF:0, MID:0, FWD:0},
      games: 0, rating_sum: 0, sofi_sum: 0, goals: 0, assists: 0, shots: 0,
      pre_assists: 0, key_passes: 0,
      passes_pct_sum: 0, passes_made: 0, tackle_pct_sum: 0, tackles_made: 0, tackle_attempts: 0, interceptions: 0, mom: 0, reds: 0, saves: 0, clean_sheet: 0, wins: 0, draws: 0, losses: 0, rating_7_games: 0
    };
  });
  (matches || []).forEach(m => {
    (m.players_ratings || []).forEach(pr => {
      if (!byName[pr.name]) {
        byName[pr.name] = {
          name: pr.name, position: pr.pos || '?', favorite_position: pr.pos || '?', last_match_position: '',
          position_counts: {GK:0, DEF:0, MID:0, FWD:0},
          games: 0, rating_sum: 0, sofi_sum: 0, goals: 0, assists: 0, shots: 0,
          pre_assists: 0, key_passes: 0,
          passes_pct_sum: 0, passes_made: 0, tackle_pct_sum: 0, tackles_made: 0, tackle_attempts: 0, interceptions: 0, mom: 0, reds: 0, saves: 0, clean_sheet: 0, wins: 0, draws: 0, losses: 0, rating_7_games: 0
        };
      }
      const p = byName[pr.name];
      const fam = normalizePlayerFamily(pr.pos);
      p.games += 1;
      p.last_match_position = pr.pos || p.last_match_position;
      p.position_counts[fam] = (p.position_counts[fam] || 0) + 1;
      p.rating_sum += Number(pr.rating || 0);
      if (Number(pr.rating || 0) >= 7) p.rating_7_games += 1;
      p.sofi_sum += Number(pr.sofi_rating || pr.rating || 0);
      p.goals += Number(pr.goals || 0);
      p.assists += Number(pr.assists || 0);
      p.pre_assists += statAny(pr, PRE_ASSIST_KEYS_JS);
      p.key_passes += statAny(pr, KEY_PASS_KEYS_JS);
      p.shots += Number(pr.shots || 0);
      p.passes_pct_sum += Number(pr.pass_pct || 0);
      p.passes_made += Number(pr.passes_made || 0);
      p.tackle_pct_sum += Number(pr.tackle_pct || 0);
      p.tackles_made += Number(pr.tackles_made || 0);
      p.tackle_attempts += Number(pr.tackle_attempts || 0);
      p.interceptions += Number(pr.interceptions || 0);
      p.mom += Number(pr.mom || 0);
      if (m.result === 'V') p.wins += 1; else if (m.result === 'E') p.draws += 1; else if (m.result === 'D') p.losses += 1;
      p.reds += Number(pr.red || 0);
      p.saves += Number(pr.saves || 0);
      p.clean_sheet += Number(pr.clean_sheet || 0);
      addExtraMatchStats(p, pr, fam, m);
    });
  });
  return Object.values(byName)
    .filter(p => p.games > 0)
    .map(p => {
      const intel = inferPlayerPositionIntel(p);
      return {
        ...p,
        position: intel.label,
        position_family: intel.family,
        position_source: intel.source,
        rating: +(p.rating_sum / Math.max(p.games, 1)).toFixed(2),
        sofi_rating: +(p.sofi_sum / Math.max(p.games, 1)).toFixed(2),
        pass_pct: +(p.passes_pct_sum / Math.max(p.games, 1)).toFixed(1),
        tackle_pct: +(p.tackle_pct_sum / Math.max(p.games, 1)).toFixed(1),
        goals_per_game: +(p.goals / Math.max(p.games, 1)).toFixed(2),
        assists_per_game: +(p.assists / Math.max(p.games, 1)).toFixed(2),
        shots_per_game: +(p.shots / Math.max(p.games, 1)).toFixed(2),
        passes_per_game: +(p.passes_made / Math.max(p.games, 1)).toFixed(2),
        tackles_per_game: +(p.tackles_made / Math.max(p.games, 1)).toFixed(2),
        interceptions_per_game: +(p.interceptions / Math.max(p.games, 1)).toFixed(2),
        saves_per_game: +(p.saves / Math.max(Number(p.position_counts?.GK || 0), 1)).toFixed(2),
        goal_involvements: Number(p.goals || 0) + Number(p.assists || 0),
        goal_involvements_per_game: +((Number(p.goals || 0) + Number(p.assists || 0)) / Math.max(p.games, 1)).toFixed(2),
        shots_per_goal: Number(p.goals || 0) > 0 ? +(Number(p.shots || 0) / Number(p.goals || 1)).toFixed(2) : null,
        shot_conversion_pct: Number(p.shots || 0) > 0 ? +((Number(p.goals || 0) / Number(p.shots || 1)) * 100).toFixed(1) : 0,
        clean_sheets_per_game: +(p.clean_sheet / Math.max(p.games, 1)).toFixed(2),
        mom_per_game: +(p.mom / Math.max(p.games, 1)).toFixed(2),
        pre_assists: Number(p.pre_assists || 0),
        key_passes: Number(p.key_passes || 0),
        pre_assists_per_game: +(Number(p.pre_assists || 0) / Math.max(p.games, 1)).toFixed(2),
        key_passes_per_game: +(Number(p.key_passes || 0) / Math.max(p.games, 1)).toFixed(2),
        win_rate: +((Number(p.wins || 0) / Math.max(p.games, 1)) * 100).toFixed(1),
        unbeaten_rate: +(((Number(p.wins || 0) + Number(p.draws || 0)) / Math.max(p.games, 1)) * 100).toFixed(1),
        points_per_game: +(((Number(p.wins || 0) * 3 + Number(p.draws || 0)) / Math.max(p.games, 1))).toFixed(2),
        regularity_pct: +((Number(p.rating_7_games || 0) / Math.max(p.games, 1)) * 100).toFixed(1),
        ...derivedExtraStats(p),
      };
    })
    .sort((a,b) => Number(b.rating || 0) - Number(a.rating || 0));
}

// ---- Estatisticas extras da EA (so contam jogos em que a EA mandou o campo) ----
function hasStat(v) { return v !== null && v !== undefined && v !== '' && Number.isFinite(Number(v)); }

function addExtraMatchStats(p, pr, fam, m) {
  // Goleiro em partida antiga (sem campo da EA): usa os gols sofridos pelo time no jogo
  if (fam === 'GK' && !hasStat(pr.goals_conceded) && m && hasStat(m.goals_against)) {
    pr = {...pr, goals_conceded: Number(m.goals_against), clean_sheet_gk: hasStat(pr.clean_sheet_gk) ? pr.clean_sheet_gk : (Number(m.goals_against) === 0 ? 1 : 0)};
  }
  if (fam === 'DEF' && !hasStat(pr.clean_sheet_def) && m && hasStat(m.goals_against)) {
    pr = {...pr, clean_sheet_def: Number(m.goals_against) === 0 ? 1 : 0};
  }
  const x = p._x || (p._x = {gc_games:0, gc:0, csgk_games:0, csgk:0, csdef_games:0, csdef:0,
    min_games:0, secs:0, idle:0, g90:0, a90:0, sh90:0, pm90:0, tk90:0, int90:0, sv90:0, sv90_secs:0,
    score_games:0, score:0, early_games:0, early:0, attrs:null});
  if (fam === 'GK' && hasStat(pr.goals_conceded)) { x.gc_games += 1; x.gc += Number(pr.goals_conceded); }
  if (fam === 'GK' && hasStat(pr.clean_sheet_gk)) { x.csgk_games += 1; x.csgk += Number(pr.clean_sheet_gk) > 0 ? 1 : 0; }
  if (fam === 'DEF' && hasStat(pr.clean_sheet_def)) { x.csdef_games += 1; x.csdef += Number(pr.clean_sheet_def) > 0 ? 1 : 0; }
  if (hasStat(pr.seconds_played) && Number(pr.seconds_played) > 0) {
    const secs = Number(pr.seconds_played);
    x.min_games += 1; x.secs += secs; x.idle += hasStat(pr.seconds_idle) ? Number(pr.seconds_idle) : 0;
    x.g90 += Number(pr.goals || 0); x.a90 += Number(pr.assists || 0); x.sh90 += Number(pr.shots || 0);
    x.pm90 += Number(pr.passes_made || 0); x.tk90 += Number(pr.tackles_made || 0); x.int90 += Number(pr.interceptions || 0);
    if (fam === 'GK') { x.sv90 += Number(pr.saves || 0); x.sv90_secs += secs; }
  }
  if (hasStat(pr.ea_score)) { x.score_games += 1; x.score += Number(pr.ea_score); }
  if (hasStat(pr.left_early) && hasStat(pr.seconds_played)) { x.early_games += 1; x.early += Number(pr.left_early) > 0 ? 1 : 0; }
  if (pr.vproattr && !x.attrs) x.attrs = pr.vproattr;
}

function derivedExtraStats(p) {
  const x = p._x || {};
  const per90 = (v, secs) => secs > 0 ? +((v / secs) * 5400).toFixed(2) : null;
  const pct = (a, b) => b > 0 ? +((a / b) * 100).toFixed(1) : null;
  return {
    goals_conceded: x.gc_games ? x.gc : null,
    goals_conceded_per_game: x.gc_games ? +(x.gc / x.gc_games).toFixed(2) : null,
    clean_sheet_gk_rate: pct(x.csgk, x.csgk_games),
    clean_sheet_def_rate: pct(x.csdef, x.csdef_games),
    minutes_played: x.min_games ? Math.round(x.secs / 60) : null,
    minutes_per_game: x.min_games ? +((x.secs / 60) / x.min_games).toFixed(1) : null,
    idle_pct: x.min_games ? pct(x.idle, x.secs) : null,
    goals_per90: per90(x.g90, x.secs),
    assists_per90: per90(x.a90, x.secs),
    goal_involvements_per90: per90(x.g90 + x.a90, x.secs),
    shots_per90: per90(x.sh90, x.secs),
    passes_per90: per90(x.pm90, x.secs),
    tackles_per90: per90(x.tk90, x.secs),
    interceptions_per90: per90(x.int90, x.secs),
    saves_per90: per90(x.sv90, x.sv90_secs),
    ea_score_per_game: x.score_games ? +(x.score / x.score_games).toFixed(1) : null,
    left_early_games: x.early_games ? x.early : null,
    left_early_pct: pct(x.early, x.early_games),
    last_vproattr: x.attrs || null,
  };
}

function playersFromMemberTotals() {
  const detailed = computePlayersForMatches(playerStatMatches());
  const detailByName = {};
  detailed.forEach(p => { detailByName[p.name] = p; });
  const rows = (DATA.players || []).map(base => {
    const d = detailByName[base.name] || {};
    const hasShotStats = base.has_shot_stats === true;
    const hasPassStats = base.has_pass_stats === true;
    const hasTackleStats = base.has_tackle_stats === true;
    const games = Math.max(Number(base.games || 0), 1);
    const merged = {
      ...d,
      ...base,
      favorite_position: base.position || d.favorite_position || d.position || '?',
      last_match_position: d.last_match_position || '',
      position_counts: d.position_counts || {GK:0, DEF:0, MID:0, FWD:0},
      sofi_rating: d.sofi_rating || base.rating || 0,
      shots: hasShotStats ? Number(base.shots || 0) : null,
      shots_per_game: hasShotStats ? Number(base.shots || 0) / games : null,
      passes_made: hasPassStats ? Number(base.passes_made || 0) : null,
      pass_pct: hasPassStats ? base.pass_pct : null,
      passes_per_game: hasPassStats ? Number(base.passes_made || 0) / games : null,
      tackles_made: hasTackleStats ? Number(base.tackles_made || 0) : null,
      tackle_pct: hasTackleStats ? base.tackle_pct : null,
      tackles_per_game: hasTackleStats ? Number(base.tackles_made || 0) / games : null,
      tackle_attempts: d.tackle_attempts || 0,
      interceptions: d.interceptions || 0,
      interceptions_per_game: d.interceptions_per_game || 0,
      saves_per_game: d.saves_per_game || 0,
      wins: d.wins || 0,
      draws: d.draws || 0,
      losses: d.losses || 0,
      reds: d.reds || 0,
      saves: d.saves || 0,
      clean_sheet: d.clean_sheet || 0,
    };
    merged.goal_involvements = Number(merged.goals || 0) + Number(merged.assists || 0);
    merged.goal_involvements_per_game = +(merged.goal_involvements / games).toFixed(2);
    merged.pre_assists = Number(base.pre_assists || d.pre_assists || 0);
    merged.key_passes = Number(base.key_passes || d.key_passes || 0);
    merged.pre_assists_per_game = +(merged.pre_assists / games).toFixed(2);
    merged.key_passes_per_game = +(merged.key_passes / games).toFixed(2);
    merged.shots_per_game = hasShotStats ? +Number(merged.shots_per_game || 0).toFixed(2) : null;
    merged.passes_per_game = hasPassStats ? +Number(merged.passes_per_game || 0).toFixed(2) : null;
    merged.shots_per_goal = hasShotStats && Number(merged.goals || 0) > 0 ? +(Number(merged.shots || 0) / Number(merged.goals || 1)).toFixed(2) : null;
    merged.shot_conversion_pct = hasShotStats && Number(merged.shots || 0) > 0 ? +((Number(merged.goals || 0) / Number(merged.shots || 1)) * 100).toFixed(1) : 0;
    merged.tackles_per_game = hasTackleStats ? +Number(merged.tackles_per_game || 0).toFixed(2) : null;
    merged.clean_sheets_per_game = +(Number(merged.clean_sheet || 0) / games).toFixed(2);
    merged.mom_per_game = +(Number(merged.mom || 0) / games).toFixed(2);
    const intel = inferPlayerPositionIntel(merged);
    return {...merged, position: intel.label, position_family: intel.family, position_source: intel.source, history_apps: intel.apps};
  });
  detailed.forEach(d => {
    if (!rows.some(p => p.name === d.name)) rows.push(d);
  });
  return rows.filter(p => Number(p.games || 0) > 0).sort((a,b) => Number(b.rating || 0) - Number(a.rating || 0));
}

function isFullPlayerScope() {
  return CURRENT_MATCH_TYPE === 'todos' && CURRENT_PERIOD === 'todos' && CURRENT_MATCH_STATUS === 'todas' && CURRENT_EDITION === 'todas';
}

function normPlayerKey(value) {
  return String(value || '').trim().toLowerCase();
}

function normPlayerKeys(value) {
  const key = normPlayerKey(value);
  const compact = key.replace(/[^a-z0-9]/g, '');
  return [key, compact].filter(Boolean);
}

function inactivePlayerKeys() {
  const keys = new Set();
  (CLUB_USER_STATUS || []).forEach(u => {
    const active = !!u.is_active && String(u.status || 'ativo').trim().toLowerCase() === 'ativo';
    if (active) return;
    [u.usuario].forEach(v => {
      normPlayerKeys(v).forEach(k => keys.add(k));
    });
  });
  return keys;
}

function filterActivePlayers(players) {
  const inactive = inactivePlayerKeys();
  return (players || []).filter(p => {
    if (isPlayerIgnored(p.name)) return false;
    if (!inactive.size) return true;
    return !normPlayerKeys(p.name).some(k => inactive.has(k));
  });
}

function currentScopeLabel() {
  const selectedMonth = String(CURRENT_PERIOD || '').match(/^mes:(\d{4})-(\d{2})$/);
  const periodLabel = {
    todos: 'todo o historico salvo',
    ult10: 'ultimas 10 partidas',
    semana: 'ultimos 7 dias',
    mes: 'mes atual',
  }[CURRENT_PERIOD] || (selectedMonth ? monthLabelFromKey(`${selectedMonth[1]}-${selectedMonth[2]}`) : (String(CURRENT_PERIOD || '').startsWith('ult') ? 'ultimas ' + String(CURRENT_PERIOD).replace('ult','') + ' partidas' : 'filtro atual'));
  const typeLabel = CURRENT_MATCH_TYPE === 'todos' ? 'todas as partidas' : CURRENT_MATCH_TYPE;
  const statusLabel = CURRENT_MATCH_STATUS === 'todas' ? 'todas' : CURRENT_MATCH_STATUS;
  return `${typeLabel} - ${periodLabel} - ${statusLabel}`;
}

function scopedPlayers() {
  return filterActivePlayers(computePlayersForMatches(playerStatMatches()));
}

function clubGamesForPlayer(name) {
  if (isPlayerIgnored(name)) return 0;
  const wanted = new Set(normPlayerKeys(name));
  if (!wanted.size) return 0;
  return ((DATA && DATA.matches) ? DATA.matches : []).reduce((total, match) => {
    const found = (match.players_ratings || []).some(pr =>
      normPlayerKeys(pr.name).some(k => wanted.has(k))
    );
    return total + (found ? 1 : 0);
  }, 0);
}

function samePlayerName(a, b) {
  const keys = new Set(normPlayerKeys(a));
  if (!keys.size) return false;
  return normPlayerKeys(b).some(k => keys.has(k));
}

function findScopedPlayerSummary(name) {
  return (scopedPlayers() || []).find(p => samePlayerName(p.name, name)) || null;
}

function roundStat(value, digits = 2) {
  const n = Number(value || 0);
  if (!Number.isFinite(n)) return 0;
  return Number(n.toFixed(digits));
}

function avgStat(values, digits = 2) {
  const list = (values || []).map(Number).filter(Number.isFinite);
  if (!list.length) return 0;
  return roundStat(list.reduce((a, b) => a + b, 0) / list.length, digits);
}

function stdStat(values) {
  const list = (values || []).map(Number).filter(Number.isFinite);
  if (list.length <= 1) return 0;
  const avg = list.reduce((a, b) => a + b, 0) / list.length;
  const variance = list.reduce((sum, n) => sum + Math.pow(n - avg, 2), 0) / list.length;
  return Math.sqrt(variance);
}

function filteredHistoryForPlayer(name) {
  const wanted = new Set(normPlayerKeys(name));
  if (!wanted.size) return [];
  const rows = [];
  (playerStatMatches() || []).forEach(m => {
    const pr = (m.players_ratings || []).find(x => normPlayerKeys(x.name).some(k => wanted.has(k)));
    if (!pr) return;
    rows.push({
      match_id: m.match_id,
      opponent: m.opponent,
      date: matchDisplayDate(m),
      timestamp: Number(m.timestamp || m.match_timestamp || 0),
      score: m.score,
      result: m.result,
      match_type: m.match_type,
      position: pr.pos || pr.position || '',
      rating: roundStat(pr.rating, 2),
      sofi_rating: roundStat(pr.sofi_rating, 2),
      goals: Number(pr.goals || 0),
      assists: Number(pr.assists || 0),
      shots: Number(pr.shots || 0),
      passes_made: Number(pr.passes_made || pr.passesMade || 0),
      pass_pct: roundStat(pr.pass_pct, 2),
      tackles_made: Number(pr.tackles_made || pr.tacklesMade || 0),
      tackle_pct: roundStat(pr.tackle_pct, 2),
      interceptions: Number(pr.interceptions || 0),
      saves: Number(pr.saves || 0),
      clean_sheet: Number(pr.clean_sheet || pr.cleanSheets || 0),
      red: Number(pr.red || pr.redcards || 0),
      mom: Number(pr.mom || 0),
    });
  });
  return rows.sort((a, b) => Number(b.timestamp || 0) - Number(a.timestamp || 0));
}

function scopedRankLabel(name) {
  const players = eligibleRankingPlayers(scopedPlayers())
    .slice()
    .sort((a, b) => Number(b.rating || 0) - Number(a.rating || 0));
  const idx = players.findIndex(p => samePlayerName(p.name, name));
  return idx >= 0 ? `${idx + 1}/${players.length}` : '-';
}

function buildScopedAnalyticsFallback(summary, history, warning = '') {
  const h = history || [];
  const games = Number(summary?.games || h.length || 0);
  const ratings = h.map(x => Number(x.rating || 0)).filter(Number.isFinite);
  const sofi = h.map(x => Number(x.sofi_rating || 0)).filter(Number.isFinite);
  const regularity = games ? roundStat((ratings.filter(x => x >= 7).length / games) * 100, 1) : 0;
  const consistency = roundStat(Math.max(0, 100 - stdStat(sofi.length ? sofi : ratings) * 20), 1);
  const goals = Number(summary?.goals || 0);
  const assists = Number(summary?.assists || 0);
  const shots = Number(summary?.shots || 0);
  const passes = Number(summary?.passes_made || 0);
  const tackles = Number(summary?.tackles_made || 0);
  const saves = Number(summary?.saves || 0);
  const interceptions = Number(summary?.interceptions || 0);
  const moms = Number(summary?.mom || 0);
  const offensive = roundStat(goals * 4 + assists * 3 + shots * 0.6, 1);
  const defensive = roundStat(tackles * 1.2 + Number(summary?.tackle_pct || 0) * 0.4 + saves * 1.5, 1);
  const analytic = roundStat(Math.min(100, Math.max(0,
    Number(summary?.rating || 0) * 8 + regularity * 0.18 + moms * 1.5 + offensive * 0.08 + defensive * 0.05
  )), 1);
  const orderedBest = h.slice().sort((a, b) => Number(b.sofi_rating || b.rating || 0) - Number(a.sofi_rating || a.rating || 0));
  return {
    player: {
      ...(summary || {}),
      name: summary?.name || '',
      position: summary?.position || '-',
      games,
    },
    history: h,
    series: h.slice().reverse().map(x => ({
      date: x.date,
      opponent: x.opponent,
      rating: x.rating,
      sofi_rating: x.sofi_rating,
      goals: x.goals,
      assists: x.assists,
    })),
    detail_games: games,
    games_with_history: games,
    display_averages: {
      rating: roundStat(summary?.rating || avgStat(ratings), 2),
      sofi_rating: roundStat(summary?.sofi_rating || avgStat(sofi), 2),
      goals_per_game: games ? roundStat(goals / games, 2) : 0,
      assists_per_game: games ? roundStat(assists / games, 2) : 0,
      shots_per_game: games ? roundStat(shots / games, 2) : 0,
      passes_per_game: games ? roundStat(passes / games, 2) : 0,
      tackles_per_game: games ? roundStat(tackles / games, 2) : 0,
      saves_per_game: Number(summary?.position_counts?.GK || 0) ? roundStat(saves / Number(summary.position_counts.GK), 2) : 0,
      interceptions_per_game: games ? roundStat(interceptions / games, 2) : 0,
      shots_per_goal: goals > 0 ? roundStat(shots / goals, 2) : null,
      clean_sheets_per_game: games ? roundStat(Number(summary?.clean_sheet || 0) / games, 2) : 0,
      mom_per_game: games ? roundStat(moms / games, 2) : 0,
      win_rate: games ? roundStat((Number(summary?.wins || 0) / games) * 100, 1) : 0,
      unbeaten_rate: games ? roundStat(((Number(summary?.wins || 0) + Number(summary?.draws || 0)) / games) * 100, 1) : 0,
      points_per_game: games ? roundStat((Number(summary?.wins || 0) * 3 + Number(summary?.draws || 0)) / games, 2) : 0,
      regularity_pct: regularity,
      pass_pct: roundStat(summary?.pass_pct, 2),
      tackle_pct: roundStat(summary?.tackle_pct, 2),
    },
    display_totals: {
      goals,
      assists,
      shots,
      passes,
      tackles,
      saves,
      interceptions,
      clean_sheets: Number(summary?.clean_sheet || 0),
      moms,
      red_cards: Number(summary?.reds || summary?.red || 0),
    },
    advanced: {
      analytic_score: analytic,
      regularity,
      consistency,
      offensive_impact: offensive,
      defensive_impact: defensive,
      clutch_score: roundStat(moms * 4 + goals + assists, 1),
      risk: Number(summary?.reds || summary?.red || 0),
      radar: {
        Finalizacao: Math.min(100, goals * 8 + shots),
        Criacao: Math.min(100, assists * 10),
        Passe: roundStat(summary?.pass_pct, 1),
        Defesa: Math.min(100, defensive),
        Consistencia: consistency,
        Decisao: Math.min(100, moms * 12 + regularity * 0.6),
      },
    },
    ranking: {rating_rank_label: scopedRankLabel(summary?.name || '')},
    trend: {status: '-'},
    team_comparison: {},
    best_match: orderedBest[0] || null,
    worst_match: orderedBest[orderedBest.length - 1] || null,
    heatmap: {profile: summary?.position || '-', zones: {}, disclaimer: 'Mapa estimado por perfil estatistico.'},
    scout_report: 'Dados calculados pelo filtro atual da tela.',
    _frontend_warning: warning,
  };
}

function mergeScopedAnalytics(data, summary, history) {
  if (!summary) return data;
  const scoped = buildScopedAnalyticsFallback(summary, history);
  return {
    ...data,
    player: {...(data.player || {}), ...scoped.player},
    history: scoped.history,
    series: scoped.series,
    detail_games: scoped.detail_games,
    games_with_history: scoped.games_with_history,
    uses_member_totals: false,
    display_averages: scoped.display_averages,
    display_totals: scoped.display_totals,
    averages: {...(data.averages || {}), ...(scoped.averages || {})},
    totals: {...(data.totals || {}), ...(scoped.totals || {})},
    advanced: {...(data.advanced || {}), ...scoped.advanced},
    ranking: scoped.ranking,
    trend: scoped.trend,
    best_match: scoped.best_match,
    worst_match: scoped.worst_match,
    heatmap: data.heatmap || scoped.heatmap,
  };
}

function emptyPlayerForCurrentFilter(base) {
  if (!base) return null;
  const intel = inferPlayerPositionIntel(base);
  return {
    ...base,
    position: intel.label || base.position || '?',
    position_family: intel.family || base.position_family || '',
    position_source: base.position_source || intel.source || 'cadastro',
    games: 0,
    rating: 0,
    sofi_rating: 0,
    goals: 0,
    assists: 0,
    goal_involvements: 0,
    goals_per_game: 0,
    assists_per_game: 0,
    goal_involvements_per_game: 0,
    shots: 0,
    shots_per_game: 0,
    passes_made: 0,
    pass_pct: 0,
    tackles_made: 0,
    tackle_pct: 0,
    tackles_per_game: 0,
    saves: 0,
    saves_per_game: 0,
    clean_sheet: 0,
    mom: 0,
    wins: 0,
    draws: 0,
    losses: 0,
    win_rate: 0,
    reds: 0,
    no_games_in_filter: true,
  };
}

function playerRosterOptions() {
  const byName = new Map();
  playersFromMemberTotals().forEach(p => byName.set(String(p.name || '').toLowerCase(), p));
  (DATA.players || []).forEach(p => {
    const k = String(p.name || '').toLowerCase();
    if (k && !byName.has(k)) byName.set(k, p);
  });
  scopedPlayers().forEach(p => {
    const k = String(p.name || '').toLowerCase();
    if (k && !byName.has(k)) byName.set(k, p);
  });
  return [...byName.values()].filter(p => p && p.name).sort((a,b) => String(a.name).localeCompare(String(b.name)));
}



function clubHistoryKey(club) {
  const id = club && club.id ? String(club.id) : 'default';
  const name = club && club.name ? String(club.name).toLowerCase().replace(/[^a-z0-9]+/g, '_') : 'club';
  return 'scout_match_history_' + id + '_' + name;
}

function validMatchIdValue(value) {
  const s = String(value || '').trim().toLowerCase();
  return s && !['none','null','undefined','0'].includes(s);
}

function stableClientMatchId(match, club) {
  if (validMatchIdValue(match?.match_id)) return String(match.match_id).trim();
  if (validMatchIdValue(match?.matchId)) return String(match.matchId).trim();
  const clubId = club && club.id ? club.id : 'club';
  return [clubId, match?.timestamp || '', match?.opponent || '', match?.score || '', match?.match_type || ''].join(':');
}

function mergeMatchHistoryForClub(club, ...groups) {
  const merged = new Map();
  groups.forEach(group => {
    (group || []).forEach(match => {
      if (!match || typeof match !== 'object') return;
      const key = stableClientMatchId(match, club);
      const old = merged.get(key) || {};
      merged.set(key, {...old, ...match, match_id: key});
    });
  });
  return [...merged.values()].sort((a,b) => Number(b.timestamp || 0) - Number(a.timestamp || 0));
}

function loadLocalMatchHistory(club) {
  try {
    return JSON.parse(localStorage.getItem(clubHistoryKey(club)) || '[]') || [];
  } catch (e) {
    console.warn('Historico local invalido', e);
    return [];
  }
}

function saveLocalMatchHistory(club, matches) {
  try {
    if (!club || !club.id) return;
    const merged = mergeMatchHistoryForClub(club, matches || []);
    localStorage.setItem(clubHistoryKey(club), JSON.stringify(merged));
  } catch (e) {
    console.warn('Nao salvou historico local', e);
  }
}

function protectDataMatchHistory() {
  if (!DATA || !DATA.club) return;
  const serverMatches = DATA.matches || [];
  const localMatches = loadLocalMatchHistory(DATA.club);
  const merged = mergeMatchHistoryForClub(DATA.club, localMatches, serverMatches);
  if (merged.length < localMatches.length) {
    DATA.matches = localMatches;
  } else {
    DATA.matches = merged;
  }
  saveLocalMatchHistory(DATA.club, DATA.matches);
}

function profileStorageKey() {
  const clubId = DATA && DATA.club ? DATA.club.id : 'default';
  return 'scout_player_profiles_' + clubId;
}

function loadLocalPlayerProfiles() {
  try {
    return JSON.parse(localStorage.getItem(profileStorageKey()) || '{}') || {};
  } catch (e) {
    return {};
  }
}

function saveLocalPlayerProfiles() {
  try {
    localStorage.setItem(profileStorageKey(), JSON.stringify(PLAYER_PROFILES || {}));
  } catch (e) {
    console.warn('Nao salvou perfis no navegador', e);
  }
}

async function loadPlayerProfiles() {
  const localProfiles = loadLocalPlayerProfiles();
  const dashboardProfiles = (DATA && DATA.player_profiles) ? DATA.player_profiles : {};
  try {
    const r = await authFetch('/api/player-profiles');
    const data = await r.json();
    // Ordem importa: o ajuste manual salvo no navegador e na sessão atual vence o cache/API da EA após sincronizar.
    PLAYER_PROFILES = {...dashboardProfiles, ...localProfiles, ...(PLAYER_PROFILES || {}), ...(data.profiles || {})};
  } catch (e) {
    PLAYER_PROFILES = {...dashboardProfiles, ...localProfiles, ...(PLAYER_PROFILES || {})};
    console.warn('Perfis manuais via API indisponiveis; usando cache local/dashboard', e);
  }
  saveLocalPlayerProfiles();
}

async function loadClubUserStatus() {
  try {
    const r = await authFetch('/api/club/users-status');
    const data = await r.json().catch(() => ({}));
    CLUB_USER_STATUS = (r.ok && Array.isArray(data.users)) ? data.users : [];
  } catch (e) {
    CLUB_USER_STATUS = [];
    console.warn('Status de usuarios indisponivel; mantendo todos os jogadores visiveis', e);
  }
  return CLUB_USER_STATUS;
}

async function savePlayerProfile(name, manualPosition, archetype, notes, playstyles=[], ignored=false, availabilityToday=undefined, availabilityDate=undefined) {
  playstyles = (playstyles || []).filter(Boolean).slice(0, 3);
  const existingProfile = PLAYER_PROFILES[name] || {};
  if (availabilityToday === undefined) availabilityToday = existingProfile.availability_today;
  if (availabilityDate === undefined) availabilityDate = existingProfile.availability_date;
  if (manualPosition || archetype || notes || playstyles.length || ignored || availabilityToday !== undefined || availabilityDate) {
    PLAYER_PROFILES[name] = {
      manual_position: manualPosition || null,
      archetype: archetype || null,
      playstyles,
      notes: notes || null,
      ignored: !!ignored,
      is_ignored: !!ignored,
      availability_today: availabilityToday,
      availability_date: availabilityDate || null,
      manual_saved_at: new Date().toISOString()
    };
    if (DATA) DATA.player_profiles = {...(DATA.player_profiles || {}), [name]: PLAYER_PROFILES[name]};
  } else {
    delete PLAYER_PROFILES[name];
    if (DATA && DATA.player_profiles) delete DATA.player_profiles[name];
  }
  saveLocalPlayerProfiles();
  const r = await authFetch('/api/player-profiles/' + encodeURIComponent(name), {
    method: 'PUT',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      manual_position: manualPosition || null,
      archetype: archetype || null,
      playstyles,
      notes: notes || null,
      ignored: !!ignored,
      availability_today: availabilityToday,
      availability_date: availabilityDate || null,
    })
  });
  if (!r.ok) throw new Error('Erro ao salvar cadastro');
  await loadPlayerProfiles();
}

async function loadData() {
  if (!isLoggedIn()) { renderAuth('login'); return; }
  updateAuthHeader();
  try {
    const r = await authFetch('/api/dashboard');
    if (!r.ok) throw new Error('Falha ao carregar dashboard');
    DATA = await r.json();
    protectDataMatchHistory();
    await loadClubUserStatus();
    await loadPlayerProfiles();
    await loadAgenda();
    render();
  } catch (e) {
    console.error(e);
  }
}

function clubImageUrl() {
  return String((DATA && DATA.club && (DATA.club.logo_url || DATA.club.image_url)) || '').trim();
}

function setClubImageStatus(msg, type='ok') {
  const status = document.getElementById('clubImageStatus');
  if (!status) return;
  status.textContent = msg;
  status.style.display = 'block';
  status.style.color = type === 'error' ? 'var(--red)' : 'var(--green)';
  if (type !== 'loading') setTimeout(() => { status.style.display = 'none'; }, type === 'error' ? 3200 : 2200);
}

function renderClubShield() {
  const url = clubImageUrl();
  if (!url) return '<div class="club-shield">&#128737;</div>';
  return `<div class="club-shield"><img src="${escapeAttr(url)}" alt="Foto do clube" onerror="this.parentElement.innerHTML='&#128737;'"></div>`;
}

function renderClubImageEditor() {
  if (!isAdmin()) return '';
  const url = clubImageUrl();
  return `
    <div class="club-settings-panel">
      <div class="club-logo-label">Configurações do Clube</div>
      <div class="club-logo-config">
        <div class="club-logo-preview">${url ? `<img src="${escapeAttr(url)}" alt="Foto atual do clube">` : '<span>Sem foto</span>'}</div>
        <div>
          <div class="club-logo-label" style="margin-bottom:6px;">Foto atual do clube</div>
          <div class="club-logo-hint">Formatos aceitos: PNG, JPG ou WEBP<br>Tamanho máximo: 2MB</div>
          <div class="club-logo-actions">
            <input id="clubLogoFile" type="file" accept="image/png,image/jpeg,image/webp" style="display:none" onchange="uploadClubLogo(this.files && this.files[0])">
            <button class="btn-mini" type="button" onclick="document.getElementById('clubLogoFile').click()">Alterar foto</button>
            <button class="btn-mini danger" type="button" onclick="removeClubLogo()">Remover foto</button>
          </div>
          <div id="clubImageStatus" class="club-image-status"></div>
        </div>
      </div>
    </div>
  `;
}

async function uploadClubLogo(file) {
  if (!file) return;
  const allowed = ['image/png', 'image/jpeg', 'image/webp'];
  if (!allowed.includes(file.type)) {
    setClubImageStatus('Use PNG, JPG ou WEBP', 'error');
    return;
  }
  if (file.size > 2 * 1024 * 1024) {
    setClubImageStatus('Imagem maior que 2MB', 'error');
    return;
  }
  const fd = new FormData();
  fd.append('file', file);
  try {
    setClubImageStatus('Enviando imagem...', 'loading');
    const r = await authFetch('/api/club-logo', { method: 'POST', body: fd });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao enviar imagem');
    if (DATA && DATA.club) {
      DATA.club.logo_url = data.logo_url || (data.club && data.club.logo_url) || '';
      DATA.club.image_url = DATA.club.logo_url;
      DATA.club.logo_path = data.logo_path || (data.club && data.club.logo_path) || '';
      DATA.club.logo_updated_at = (data.club && data.club.logo_updated_at) || DATA.club.logo_updated_at;
    }
    render();
    setTimeout(() => setClubImageStatus('Foto do clube salva', 'ok'), 50);
  } catch (e) {
    setClubImageStatus(e.message || 'Erro ao enviar imagem', 'error');
  } finally {
    const input = document.getElementById('clubLogoFile');
    if (input) input.value = '';
  }
}

async function removeClubLogo() {
  if (!clubImageUrl()) {
    setClubImageStatus('O clube ainda não tem foto', 'error');
    return;
  }
  if (!confirm('Remover a foto atual do clube?')) return;
  try {
    setClubImageStatus('Removendo imagem...', 'loading');
    const r = await authFetch('/api/club-logo', { method: 'DELETE' });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao remover imagem');
    if (DATA && DATA.club) {
      DATA.club.logo_url = '';
      DATA.club.image_url = '';
      DATA.club.logo_path = '';
      DATA.club.logo_updated_at = data.club && data.club.logo_updated_at;
    }
    render();
    setTimeout(() => setClubImageStatus('Foto removida', 'ok'), 50);
  } catch (e) {
    setClubImageStatus(e.message || 'Erro ao remover imagem', 'error');
  }
}
function renderConfiguracoesClube() {
  return `
    <div class="section-title">Configurações do Clube</div>
    <div style="color:var(--text-2);font-size:12px;line-height:1.5;margin-bottom:14px;">Somente administradores podem alterar a foto do clube. Jogadores apenas visualizam a imagem nas telas do scout.</div>
    <div class="club-card" style="padding:0;margin:0 0 18px;">
      <div class="club-info">
        ${renderClubShield()}
        <div style="flex:1;min-width:0;">
          <div class="club-name">${DATA && DATA.club ? escapeAttr(DATA.club.name || 'Clube') : 'Clube'}</div>
          <div class="club-meta">Foto exibida para todos os usuários do clube</div>
        </div>
      </div>
    </div>
    ${renderClubImageEditor()}
  `;
}
function render() {
  const c = document.getElementById('content');
  
  if (!DATA || !DATA.club) {
    if (isOwnerAdmin()) {
      if (!['owner-users','owner-clubs','ajuda'].includes(CURRENT_TAB)) CURRENT_TAB = 'owner-users';
      c.innerHTML = `
        <div class="club-card">
          <div class="club-info">
            <div class="club-shield">&#9881;</div>
            <div style="flex:1;min-width:0;">
              <div class="club-name">Painel master</div>
              <div class="club-meta">Gerencie usu&aacute;rios e clubes cadastrados sem depender de sincroniza&ccedil;&atilde;o do clube</div>
            </div>
          </div>
        </div>
        <div class="tabs">
          <div class="tab ${CURRENT_TAB==='owner-users'?'active':''}" onclick="setTab('owner-users')">USU&Aacute;RIOS</div>
          <div class="tab ${CURRENT_TAB==='owner-clubs'?'active':''}" onclick="setTab('owner-clubs')">CLUBES</div>
          <div class="tab ${CURRENT_TAB==='ajuda'?'active':''}" onclick="setTab('ajuda')">AJUDA</div>
        </div>
        <div class="container">
          <div id="tabContent"></div>
        </div>
      `;
      renderTab();
      return;
    }
    if (!isAdmin() && ['jogadores','comparar','cadastro','alertas','config','owner-users','owner-clubs'].includes(CURRENT_TAB)) CURRENT_TAB = 'visao';
  c.innerHTML = `
      <div class="empty-state">
        <div class="empty-icon">⚽</div>
        <div class="empty-title">Nenhum clube sincronizado</div>
        <div class="empty-text">Clique no botão abaixo para sincronizar seu clube EA FC</div>
        <button class="btn-primary" onclick="startSync()">↻ SINCRONIZAR CLUBE</button>
      </div>`;
    return;
  }
  
  if (!isAdmin() && ['jogadores','comparar','cadastro','alertas','config','owner-users','owner-clubs'].includes(CURRENT_TAB)) CURRENT_TAB = 'visao';
  c.innerHTML = `
    <div class="club-card">
      <div class="club-info">
        ${renderClubShield()}
        <div style="flex:1;min-width:0;">
          <div class="club-name">${DATA.club.name}</div>
          <div class="club-meta">${filterActivePlayers(computePlayersForMatches(DATA.matches || [])).length} jogadores ativos com partidas no clube &middot; ${DATA.matches?.length || 0} partidas</div>
        </div>
      </div>
    </div>
    
    <div class="tabs">
      <div class="tab ${CURRENT_TAB==='visao'?'active':''}" onclick="setTab('visao')">VIS&Atilde;O</div>
      <div class="tab ${CURRENT_TAB==='meu-scout'?'active':''}" onclick="setTab('meu-scout')">MEU SCOUT</div>
      <div class="tab ${CURRENT_TAB==='jogadores'?'active':''}" onclick="setTab('jogadores')">JOGADORES</div>
      <div class="tab ${CURRENT_TAB==='rankings'?'active':''}" onclick="setTab('rankings')">RANKINGS</div>
      <div class="tab ${CURRENT_TAB==='frequencia'?'active':''}" onclick="setTab('frequencia')">FREQU&Ecirc;NCIA</div>
      <div class="tab ${CURRENT_TAB==='comparar'?'active':''}" onclick="setTab('comparar')">COMPARAR</div>
      <div class="tab ${CURRENT_TAB==='confrontos'?'active':''}" onclick="setTab('confrontos')">CONFRONTOS</div>
      <div class="tab ${CURRENT_TAB==='time-ideal'?'active':''}" onclick="setTab('time-ideal')">TIME IDEAL</div>
      <div class="tab ${CURRENT_TAB==='trofeus'?'active':''}" onclick="setTab('trofeus')">TROF&Eacute;US</div>
      ${isAdmin() ? `<div class="tab ${CURRENT_TAB==='cadastro'?'active':''}" onclick="setTab('cadastro')">CADASTRO</div>` : ''}
      ${isAdmin() ? `<div class="tab ${CURRENT_TAB==='alertas'?'active':''}" onclick="setTab('alertas')">ALERTAS</div>` : ''}
      ${isAdmin() ? `<div class="tab ${CURRENT_TAB==='config'?'active':''}" onclick="setTab('config')">CONFIG</div>` : ''}
      ${isOwnerAdmin() ? `<div class="tab ${CURRENT_TAB==='owner-users'?'active':''}" onclick="setTab('owner-users')">USU&Aacute;RIOS</div>` : ''}
      ${isOwnerAdmin() ? `<div class="tab ${CURRENT_TAB==='owner-clubs'?'active':''}" onclick="setTab('owner-clubs')">CLUBES</div>` : ''}
      <div class="tab ${CURRENT_TAB==='playstyles'?'active':''}" onclick="setTab('playstyles')">ESTILOS</div>
      <div class="tab ${CURRENT_TAB==='adversarios'?'active':''}" onclick="setTab('adversarios')">ADVERS&Aacute;RIOS</div>
      <div class="tab ${CURRENT_TAB==='mercado'?'active':''}" onclick="setTab('mercado')">AN&Aacute;LISE MERCADO</div>
      <div class="tab ${CURRENT_TAB==='ajuda'?'active':''}" onclick="setTab('ajuda')">AJUDA</div>
      <div class="tab ${CURRENT_TAB==='agenda'?'active':''}" onclick="setTab('agenda')">AGENDA</div>
    </div>
    
    ${availableEditions().length > 1 || CURRENT_EDITION !== 'todas' ? `
    <div class="period-filter">
      <div class="period edition ${CURRENT_EDITION==='todas'?'active':''}" onclick="setEdition('todas', event)">TODAS EDI&Ccedil;&Otilde;ES</div>
      ${availableEditions().map(ed => `<div class="period edition ${CURRENT_EDITION===ed.key?'active':''}" onclick="setEdition('${ed.key}', event)">${ed.label}</div>`).join('')}
    </div>` : ''}
    <div class="period-filter"${availableEditions().length > 1 || CURRENT_EDITION !== 'todas' ? ' style="margin-top:-10px;"' : ''}>
      <div class="period ${CURRENT_PERIOD==='todos'?'active':''}" onclick="setPeriod('todos', event)">TODOS</div>
      <div class="period-dropdown">
        <button class="period period-menu-btn ${/^ult[1-7]$/.test(String(CURRENT_PERIOD))?"active":""}" type="button" onclick="togglePeriodMenu(event)">
          ${/^ult[1-7]$/.test(String(CURRENT_PERIOD)) ? 'ULT. ' + String(CURRENT_PERIOD).replace('ult','') : 'ULTIMOS JOGOS'} ▾
        </button>
        <div class="period-menu">
          ${[1,2,3,4,5,6,7].map(n => `<button type="button" class="period-menu-item ${CURRENT_PERIOD==="ult"+n?"active":""}" onclick="setPeriod('ult${n}', event)">Ultimos ${n} jogo${n>1?"s":""}</button>`).join('')}
        </div>
      </div>
      <div class="period ${CURRENT_PERIOD==='ult10'?'active':''}" onclick="setPeriod('ult10', event)">ÚLT. 10</div>
      <div class="period ${CURRENT_PERIOD==='semana'?'active':''}" onclick="setPeriod('semana', event)">SEMANA</div>
      <div class="period ${CURRENT_PERIOD==='mes'?'active':''}" onclick="setPeriod('mes', event)">MÊS</div>
      <div class="period-dropdown">
        <button class="period period-menu-btn ${String(CURRENT_PERIOD).startsWith('mes:')?'active':''}" type="button" onclick="togglePeriodMenu(event)">
          ${String(CURRENT_PERIOD).startsWith('mes:') ? monthLabelFromKey(String(CURRENT_PERIOD).slice(4)).toUpperCase() : 'ESCOLHER MÊS'} ▾
        </button>
        <div class="period-menu">
          ${availableHistoryMonths().map(key => `<button type="button" class="period-menu-item ${CURRENT_PERIOD===`mes:${key}`?'active':''}" onclick="setPeriod('mes:${key}', event)">${monthLabelFromKey(key)}</button>`).join('') || '<div style="padding:10px;color:var(--text-2);font-size:12px;">Sem meses no histórico</div>'}
        </div>
      </div>
    </div>
    
    <div class="period-filter" style="margin-top:-10px;">
      <div class="period matchtype ${CURRENT_MATCH_TYPE==='todos'?'active':''}" onclick="setMatchType('todos', event)">TODAS PARTIDAS</div>
      <div class="period matchtype ${CURRENT_MATCH_TYPE==='liga'?'active':''}" onclick="setMatchType('liga', event)">LIGA</div>
      <div class="period matchtype ${CURRENT_MATCH_TYPE==='copa'?'active':''}" onclick="setMatchType('copa', event)">COPA</div>
      <div class="period matchtype ${CURRENT_MATCH_TYPE==='amistoso'?'active':''}" onclick="setMatchType('amistoso', event)">AMISTOSO</div>
    </div>
    <div class="period-filter" style="margin-top:-10px;">
      <div class="period matchstatus ${CURRENT_MATCH_STATUS==='validas'?'active':''}" onclick="setMatchStatus('validas', event)">V&Aacute;LIDAS</div>
      <div class="period matchstatus ${CURRENT_MATCH_STATUS==='quitadas'?'active':''}" onclick="setMatchStatus('quitadas', event)">QUITADAS</div>
      <div class="period matchstatus ${CURRENT_MATCH_STATUS==='desconsideradas'?'active':''}" onclick="setMatchStatus('desconsideradas', event)">DESCONSID.</div>
      <div class="period matchstatus ${CURRENT_MATCH_STATUS==='todas'?'active':''}" onclick="setMatchStatus('todas', event)">TODAS</div>
    </div>

    
    <div class="container">
      <div id="tabContent"></div>
    </div>
  `;
  
  if (!isAdmin()) {
    document.querySelectorAll('.tab').forEach(el => {
      if (['JOGADORES','COMPARAR','CADASTRO','ALERTAS','CONFIG','USUÁRIOS','USUARIOS'].includes((el.textContent || '').trim())) el.remove();
    });
  }
  renderTab();
}

function setTab(t, ev) {
  CURRENT_TAB = t;
  document.querySelectorAll('.tab').forEach(el => {
    el.classList.remove('active');
    const click = el.getAttribute('onclick') || '';
    if (click.includes(`setTab('${t}')`) || click.includes(`setTab('${t}',`)) {
      el.classList.add('active');
    }
  });
  const target = ev && ev.target ? ev.target : (typeof event !== 'undefined' && event && event.target ? event.target : null);
  if (target && target.classList) target.classList.add('active');
  if (!isAdmin()) {
    document.querySelectorAll('.tab').forEach(el => {
      if (['JOGADORES','COMPARAR','CADASTRO','ALERTAS','CONFIG','USUÁRIOS','USUARIOS'].includes((el.textContent || '').trim())) el.remove();
    });
  }
  renderTab();
}

function renderTab() {
  const tc = document.getElementById('tabContent');
  if (!tc) return;
  
  if (CURRENT_TAB === 'visao') tc.innerHTML = renderVisao();
  else if (CURRENT_TAB === 'meu-scout') tc.innerHTML = renderMeuScout();
  else if (CURRENT_TAB === 'jogadores') tc.innerHTML = renderJogadores();
  else if (CURRENT_TAB === 'rankings') {
    tc.innerHTML = '<div class="loading"><div class="spinner"></div> Carregando rankings...</div>';
    loadTrophies().then(() => {
      const t = document.getElementById('tabContent');
      if (t && CURRENT_TAB === 'rankings') t.innerHTML = renderRankings();
    });
  }
  else if (CURRENT_TAB === 'frequencia') tc.innerHTML = renderFrequencia();
  else if (CURRENT_TAB === 'comparar') { tc.innerHTML = renderComparar(); renderCompareBars(); }
  else if (CURRENT_TAB === 'confrontos') tc.innerHTML = renderConfrontos();
  else if (CURRENT_TAB === 'time-ideal') tc.innerHTML = renderTimeIdeal();
  else if (CURRENT_TAB === 'trofeus') {
    tc.innerHTML = '<div class="loading"><div class="spinner"></div> Carregando trof&eacute;us...</div>';
    loadTrophies().then(() => {
      const t = document.getElementById('tabContent');
      if (t && CURRENT_TAB === 'trofeus') t.innerHTML = renderTrofeus();
    });
  }
  else if (CURRENT_TAB === 'cadastro' && isAdmin()) { tc.innerHTML = '<div class="loading"><div class="spinner"></div> Carregando cadastro...</div>'; loadClubUsers().then(() => { const t=document.getElementById('tabContent'); if (t && CURRENT_TAB === 'cadastro') t.innerHTML = renderCadastroJogadores(); }); }
  else if (CURRENT_TAB === 'alertas' && isAdmin()) {
    tc.innerHTML = '<div class="loading"><div class="spinner"></div> Carregando alertas...</div>';
    Promise.all([loadClubUsers(), loadPlayerProfiles()]).then(() => {
      const t = document.getElementById('tabContent');
      if (t && CURRENT_TAB === 'alertas') t.innerHTML = renderAlertasCadastro();
    });
  }
  else if (CURRENT_TAB === 'config' && isAdmin()) tc.innerHTML = renderConfiguracoesClube();
  else if (CURRENT_TAB === 'owner-users' && isOwnerAdmin()) { tc.innerHTML = '<div class="loading"><div class="spinner"></div> Carregando usu&aacute;rios...</div>'; loadOwnerUsers().then(() => { const t=document.getElementById('tabContent'); if (t && CURRENT_TAB === 'owner-users') t.innerHTML = renderOwnerUsersAdmin(); }); }
  else if (CURRENT_TAB === 'owner-clubs' && isOwnerAdmin()) { tc.innerHTML = '<div class="loading"><div class="spinner"></div> Carregando clubes...</div>'; loadOwnerClubs().then(() => { const t=document.getElementById('tabContent'); if (t && CURRENT_TAB === 'owner-clubs') t.innerHTML = renderOwnerClubsAdmin(); }).catch(e => { const t=document.getElementById('tabContent'); if (t) t.innerHTML = `<div class="empty-state" style="padding:40px 20px;"><div class="empty-text">Erro ao carregar clubes: ${escapeAttr(e.message || e)}</div></div>`; }); }
  else if (CURRENT_TAB === 'playstyles') tc.innerHTML = renderPlaystyles();
  else if (CURRENT_TAB === 'adversarios') tc.innerHTML = renderAdversarios();
  else if (CURRENT_TAB === 'mercado') tc.innerHTML = renderAnaliseMercado();
  else if (CURRENT_TAB === 'ajuda') tc.innerHTML = renderAjuda();
  else if (['jogadores','comparar','cadastro','alertas','config','owner-users','owner-clubs'].includes(CURRENT_TAB) && (!isAdmin() || (['owner-users','owner-clubs'].includes(CURRENT_TAB) && !isOwnerAdmin()))) { CURRENT_TAB = 'visao'; tc.innerHTML = renderVisao(); }
  else if (CURRENT_TAB === 'agenda') tc.innerHTML = renderAgenda();
}

function computeStatsFor(matches) {
  const out = {wins:0, draws:0, losses:0, goals_for:0, goals_against:0, clean_sheets:0, matches_played: matches.length, best_streak: 0};
  let streak = 0;
  matches.slice().reverse().forEach(m => {
    out.goals_for += m.goals_for || 0;
    out.goals_against += m.goals_against || 0;
    if (m.goals_against === 0) out.clean_sheets++;
    if (m.result === 'V') { out.wins++; streak++; if (streak > out.best_streak) out.best_streak = streak; }
    else if (m.result === 'E') { out.draws++; streak = 0; }
    else { out.losses++; streak = 0; }
  });
  out.goal_diff = out.goals_for - out.goals_against;
  out.win_rate = matches.length ? Math.round((out.wins / matches.length) * 100) : 0;
  out.goals_per_match = matches.length ? +(out.goals_for / matches.length).toFixed(2) : 0;
  return out;
}

function calcOpponentAvgClient(matches) {
  const byOpp = {};
  (matches || []).forEach(m => {
    const opp = m.opponent || 'Adversário';
    if (!byOpp[opp]) byOpp[opp] = {games:0, gf:0, ga:0};
    byOpp[opp].games += 1;
    byOpp[opp].gf += Number(m.goals_for || 0);
    byOpp[opp].ga += Number(m.goals_against || 0);
  });
  return Object.entries(byOpp).map(([opponent, d]) => ({
    opponent,
    games: d.games,
    avg_gf: +(d.gf / Math.max(d.games, 1)).toFixed(1),
    avg_ga: +(d.ga / Math.max(d.games, 1)).toFixed(1),
  })).sort((a,b) => b.avg_gf - a.avg_gf).slice(0, 10);
}

function buildOpponentHistoryRows(matches) {
  const byOpp = {};
  (matches || []).forEach(m => {
    const opponent = String(m.opponent || 'Adversario').trim() || 'Adversario';
    const key = opponent.toLowerCase();
    if (!byOpp[key]) {
      byOpp[key] = {
        opponent,
        games: 0,
        wins: 0,
        draws: 0,
        losses: 0,
        gf: 0,
        ga: 0,
        matches: [],
      };
    }
    const row = byOpp[key];
    row.games += 1;
    if (m.result === 'V') row.wins += 1;
    else if (m.result === 'E') row.draws += 1;
    else if (m.result === 'D') row.losses += 1;
    row.gf += Number(m.goals_for || 0);
    row.ga += Number(m.goals_against || 0);
    row.matches.push(m);
  });
  return Object.values(byOpp).map(row => {
    const ordered = row.matches.slice().sort((a,b) => Number(a.timestamp || 0) - Number(b.timestamp || 0));
    const latest = row.matches.slice().sort((a,b) => Number(b.timestamp || 0) - Number(a.timestamp || 0))[0] || {};
    const sequence = ordered.map(m => String(m.result || '-').slice(0, 1).toUpperCase()).join('');
    const recentSequence = ordered.slice(-12).map(m => String(m.result || '-').slice(0, 1).toUpperCase()).join('');
    const winRate = Math.round((row.wins / Math.max(row.games, 1)) * 100);
    return {
      ...row,
      sequence,
      recentSequence,
      winRate,
      lastDate: matchDisplayDate(latest),
      lastScore: latest.score || `${latest.goals_for || 0}-${latest.goals_against || 0}`,
      lastResult: latest.result || '-',
      goalDiff: row.gf - row.ga,
    };
  }).sort((a,b) =>
    Number(b.games || 0) - Number(a.games || 0) ||
    Number(b.winRate || 0) - Number(a.winRate || 0) ||
    String(a.opponent || '').localeCompare(String(b.opponent || ''))
  );
}

function resultSequenceHtml(seq) {
  return String(seq || '').split('').map(r => {
    const cls = r === 'V' ? 'v' : r === 'E' ? 'e' : r === 'D' ? 'd' : '';
    return `<span class="result-dot ${cls}">${escapeAttr(r)}</span>`;
  }).join('');
}

function opponentHistoryFilteredRows(query) {
  const q = normalizePlayerLookup(query);
  const rows = buildOpponentHistoryRows(playerStatMatches());
  if (!q) return rows.slice(0, 10);
  const starts = rows.filter(r => normalizePlayerLookup(r.opponent).startsWith(q));
  return starts.length ? starts : rows.filter(r => normalizePlayerLookup(r.opponent).includes(q));
}

function renderOpponentHistoryTable(query = '') {
  const rows = opponentHistoryFilteredRows(query);
  if (!rows.length) {
    return '<div class="empty-state" style="padding:30px 20px;">Nenhum advers&aacute;rio encontrado neste filtro</div>';
  }
  return `
    <div class="opponent-table-wrap" style="margin-bottom:22px;">
      <table class="opponent-table opponent-history-table">
        <thead>
          <tr>
            <th>#</th><th>Advers&aacute;rio</th><th>Jogos</th><th>V/E/D</th><th>Win</th><th>Gols</th><th>Saldo</th><th>Retrospecto</th><th>&Uacute;ltimo</th>
          </tr>
        </thead>
        <tbody>
          ${rows.map((r, idx) => `
            <tr>
              <td data-label="#">${idx + 1}</td>
              <td data-label="Advers&aacute;rio"><button type="button" class="opponent-link" data-opponent="${escapeAttr(r.opponent)}" onclick="showOpponentHistory(this.dataset.opponent)">${escapeAttr(r.opponent)}</button></td>
              <td data-label="Jogos">${escapeAttr(r.games)}</td>
              <td data-label="V/E/D">${escapeAttr(r.wins)} / ${escapeAttr(r.draws)} / ${escapeAttr(r.losses)}</td>
              <td data-label="Win">${escapeAttr(r.winRate)}%</td>
              <td data-label="Gols">${escapeAttr(r.gf)}-${escapeAttr(r.ga)}</td>
              <td data-label="Saldo">${escapeAttr(r.goalDiff > 0 ? '+' + r.goalDiff : r.goalDiff)}</td>
              <td data-label="Retrospecto"><div class="result-sequence" title="${escapeAttr(r.sequence)}">${resultSequenceHtml(r.recentSequence)}</div></td>
              <td data-label="&Uacute;ltimo">${escapeAttr(r.lastDate)} &middot; <span class="vs-tag ${String(r.lastResult || '').toLowerCase()}">${escapeAttr(r.lastResult)}</span> ${escapeAttr(r.lastScore)}</td>
            </tr>
          `).join('')}
        </tbody>
      </table>
    </div>
  `;
}

function filterOpponentHistory(input) {
  const target = document.getElementById('opponentHistoryResults');
  if (!target) return;
  target.innerHTML = renderOpponentHistoryTable(input && input.value ? input.value : '');
}

function renderOpponentHistory() {
  const matches = playerStatMatches();
  const rows = buildOpponentHistoryRows(matches);
  const scopeLabel = currentScopeLabel();
  if (!rows.length) {
    return `
      <div class="section-title">Hist&oacute;rico por advers&aacute;rio &middot; ${escapeAttr(scopeLabel)}</div>
      <div class="empty-state" style="padding:30px 20px;">Nenhuma partida salva neste filtro</div>
    `;
  }
  return `
    <div class="section-title">Hist&oacute;rico por advers&aacute;rio &middot; ${escapeAttr(scopeLabel)}</div>
    <div class="opponent-history-tools">
      <input class="opponent-history-search" type="search" placeholder="Buscar advers&aacute;rio: pal, desa..." oninput="filterOpponentHistory(this)">
      <div class="opponent-history-hint">Top 10 por jogos &middot; digite para pesquisar</div>
    </div>
    <div id="opponentHistoryResults">${renderOpponentHistoryTable('')}</div>
  `;
}

function showOpponentHistory(opponent) {
  const wanted = String(opponent || '').trim().toLowerCase();
  const matches = playerStatMatches()
    .filter(m => String(m.opponent || '').trim().toLowerCase() === wanted)
    .sort((a,b) => Number(b.timestamp || 0) - Number(a.timestamp || 0));
  if (!matches.length) return;
  const summary = buildOpponentHistoryRows(matches)[0] || {};
  const rows = matches.map((m, idx) => {
    const resultLabel = m.result === 'V' ? 'Vit&oacute;ria' : m.result === 'E' ? 'Empate' : 'Derrota';
    const score = m.score || `${m.goals_for || 0}-${m.goals_against || 0}`;
    return `
      <tr>
        <td data-label="#">${idx + 1}</td>
        <td data-label="Data">${escapeAttr(matchDisplayDate(m))}</td>
        <td data-label="Hora">${escapeAttr(matchDisplayTime(m))}</td>
        <td data-label="Tipo">${escapeAttr(m.match_type || '-')}</td>
        <td data-label="Placar"><strong>${escapeAttr(score)}</strong></td>
        <td data-label="Resultado"><span class="vs-tag ${String(m.result || '').toLowerCase()}">${escapeAttr(resultLabel)}</span></td>
        <td data-label="MOM">${escapeAttr(m.mom || '-')}${m.mom_rating ? ' &middot; ' + escapeAttr(m.mom_rating) : ''}</td>
        <td data-label="Usu&aacute;rios deles" style="min-width:180px;font-size:12px;line-height:1.5;">${opponentPlayersInline(m)}</td>
        <td data-label="ID">${escapeAttr(m.match_id || '-')}</td>
      </tr>
    `;
  }).join('');
  document.getElementById('modalContent').innerHTML = `
    <h2>${escapeAttr(summary.opponent || opponent)}</h2>
    <div class="analytics-cards" style="margin:12px 0 16px;">
      <div class="analytics-card"><div class="v">${escapeAttr(summary.games || 0)}</div><div class="l">Jogos</div></div>
      <div class="analytics-card"><div class="v">${escapeAttr((summary.wins || 0) + '/' + (summary.draws || 0) + '/' + (summary.losses || 0))}</div><div class="l">V/E/D</div></div>
      <div class="analytics-card"><div class="v">${escapeAttr(summary.winRate || 0)}%</div><div class="l">Win</div></div>
      <div class="analytics-card"><div class="v">${escapeAttr((summary.gf || 0) + '-' + (summary.ga || 0))}</div><div class="l">Gols</div></div>
    </div>
    <div class="result-sequence" style="max-width:none;margin-bottom:14px;" title="${escapeAttr(summary.sequence || '')}">${resultSequenceHtml(summary.sequence || '')}</div>
    <div class="opponent-table-wrap">
      <table class="opponent-table opponent-games-table">
        <thead><tr><th>#</th><th>Data</th><th>Hora</th><th>Tipo</th><th>Placar</th><th>Resultado</th><th>MOM</th><th>Usu&aacute;rios deles</th><th>ID</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
    </div>
  `;
  document.getElementById('modal').classList.add('active');
}

function avgFrom(values) {
  const nums = (values || []).map(Number).filter(v => Number.isFinite(v));
  return nums.length ? nums.reduce((a,b) => a + b, 0) / nums.length : 0;
}

function computeAdvancedGeneralStats(matches) {
  const out = {
    player_apps: 0,
    avg_players: 0,
    total_shots: 0,
    shots_per_match: 0,
    avg_pass_pct: 0,
    avg_tackle_pct: 0,
    tackles_made: 0,
    saves: 0,
    red_cards: 0,
    moms: 0,
    games_3gf: 0,
    games_3ga: 0,
    comeback_wins: 0,
    best_attack: 0,
    worst_defense: 0,
    best_diff: 0,
    worst_diff: 0,
    scoreless_games: 0,
    conceded_games: 0,
    avg_sofi: 0,
    avg_ea: 0,
  };
  const passVals = [];
  const tackleVals = [];
  const sofiVals = [];
  const eaVals = [];
  (matches || []).forEach(m => {
    const gf = Number(m.goals_for || 0);
    const ga = Number(m.goals_against || 0);
    out.best_attack = Math.max(out.best_attack, gf);
    out.worst_defense = Math.max(out.worst_defense, ga);
    out.best_diff = Math.max(out.best_diff, gf - ga);
    out.worst_diff = Math.min(out.worst_diff, gf - ga);
    if (gf >= 3) out.games_3gf += 1;
    if (ga >= 3) out.games_3ga += 1;
    if (gf === 0) out.scoreless_games += 1;
    if (ga > 0) out.conceded_games += 1;
    const prs = m.players_ratings || [];
    out.player_apps += prs.length;
    prs.forEach(p => {
      out.total_shots += Number(p.shots || 0);
      out.tackles_made += Number(p.tackles_made || 0);
      out.saves += Number(p.saves || 0);
      out.red_cards += Number(p.red || 0);
      out.moms += Number(p.mom || 0);
      if (Number(p.pass_pct || 0) > 0) passVals.push(Number(p.pass_pct || 0));
      if (Number(p.tackle_pct || 0) > 0) tackleVals.push(Number(p.tackle_pct || 0));
      if (Number(p.sofi_rating || 0) > 0) sofiVals.push(Number(p.sofi_rating || 0));
      if (Number(p.rating || 0) > 0) eaVals.push(Number(p.rating || 0));
    });
  });
  const games = Math.max((matches || []).length, 1);
  out.avg_players = +(out.player_apps / games).toFixed(1);
  out.shots_per_match = +(out.total_shots / games).toFixed(1);
  out.avg_pass_pct = +avgFrom(passVals).toFixed(1);
  out.avg_tackle_pct = +avgFrom(tackleVals).toFixed(1);
  out.avg_sofi = +avgFrom(sofiVals).toFixed(2);
  out.avg_ea = +avgFrom(eaVals).toFixed(2);
  return out;
}

function miniGeneralCard(label, value, tone='') {
  return `<div class="stat-card"><div class="stat-value ${tone}">${value}</div><div class="stat-label">${label}</div></div>`;
}

function monthlyWinRateSeries(matches) {
  const byMonth = new Map();
  (matches || []).forEach(m => {
    const ts = Number(m && (m.timestamp || m.match_timestamp));
    if (!Number.isFinite(ts) || ts <= 0) return;
    const d = new Date(ts * 1000);
    const key = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}`;
    const row = byMonth.get(key) || {key, games: 0, wins: 0};
    row.games += 1;
    if (m.result === 'V') row.wins += 1;
    byMonth.set(key, row);
  });
  return [...byMonth.values()]
    .sort((a, b) => a.key.localeCompare(b.key))
    .map(row => ({...row, winRate: Math.round((row.wins / Math.max(row.games, 1)) * 100)}));
}

function renderMonthlyWinRateChart(matches) {
  const series = monthlyWinRateSeries(matches);
  if (!series.length) return '';
  return `
    <div class="monthly-winrate-chart">
      <div class="section-title" style="margin:0 0 6px;">📈 Evolução do Win Rate por Mês</div>
      <div class="monthly-winrate-subtitle">Histórico do clube respeitando os filtros de tipo e status.</div>
      <div class="monthly-winrate-bars">
        ${series.map(row => `
          <div class="monthly-winrate-col" title="${monthLabelFromKey(row.key)}: ${row.winRate}% em ${row.games} jogo${row.games === 1 ? '' : 's'}">
            <div class="monthly-winrate-value">${row.winRate}%</div>
            <div class="monthly-winrate-bar" style="height:${Math.max(row.winRate, 2)}%"></div>
            <div class="monthly-winrate-label">${monthLabelFromKey(row.key).slice(0, 3).toUpperCase()}</div>
          </div>`).join('')}
      </div>
    </div>`;
}

function renderVisao() {
  const matches = filteredMatches();
  const trendMatches = applyMatchFilters((DATA && DATA.matches) ? DATA.matches : [], {includePeriod:false});
  const playersInClub = computePlayersForMatches(matches);
  const s = computeStatsFor(matches);
  const adv = computeAdvancedGeneralStats(matches);
  const wr = s.win_rate || 0;
  const passPct = adv.avg_pass_pct || 0;
  const tackPct = adv.avg_tackle_pct || 0;
  const offense = matches.length ? Math.min(100, Math.round(((s.goals_per_match || 0) * 18) + ((adv.shots_per_match || 0) * 4))) : 0;
  
  let html = `
    <div class="stats-grid">
      <div class="stat-card highlight">
        <div class="stat-value green">${wr}%</div>
        <div class="stat-label">Win Rate</div>
      </div>
      <div class="stat-card">
        <div class="stat-value green">${s.goals_for || 0}</div>
        <div class="stat-label">Gols Pró</div>
      </div>
      <div class="stat-card">
        <div class="stat-value red">${s.goals_against || 0}</div>
        <div class="stat-label">Gols Contra</div>
      </div>
      <div class="stat-card">
        <div class="stat-value green">${s.goal_diff || 0}</div>
        <div class="stat-label">Saldo</div>
      </div>
      <div class="stat-card">
        <div class="stat-value compound">
          <span class="green">${s.wins || 0}</span><span style="color:#555">/</span>
          <span class="yellow">${s.draws || 0}</span><span style="color:#555">/</span>
          <span class="red">${s.losses || 0}</span>
        </div>
        <div class="stat-label">${s.matches_played || 0} jogos</div>
      </div>
      <div class="stat-card">
        <div class="stat-value">${s.goals_per_match || 0}</div>
        <div class="stat-label">Gols/Jogo</div>
      </div>
      <div class="stat-card">
        <div class="stat-value">${adv.shots_per_match || 0}</div>
        <div class="stat-label">Chutes/Jogo</div>
      </div>
      <div class="stat-card">
        <div class="stat-value">${s.clean_sheets || 0}</div>
        <div class="stat-label">Sem Sofrer Gol</div>
      </div>
    </div>
    
    <div class="circles-grid">
      ${circle(wr, 'WIN RATE')}
      ${circle(passPct, '% PASSES')}
      ${circle(tackPct, '% DIVIDIDAS')}
      ${circle(offense, 'OFENSIVIDADE')}
    </div>
    ${renderMonthlyWinRateChart(trendMatches)}
    
    <div class="stat-card highlight" style="display:flex;align-items:center;gap:16px;justify-content:flex-start;text-align:left;padding:20px;">
      <div style="font-size:32px;color:var(--yellow);">⭐</div>
      <div>
        <div style="font-size:28px;font-weight:800;color:var(--green);">${s.best_streak || 0}</div>
        <div class="stat-label">Melhor Sequência de Vitórias</div>
      </div>
    </div>
    ${renderEaClubSeason()}
    ${renderTeamVolume(matches)}
  `;

  html += `
    <div class="section-title">📌 Métricas Gerais do Clube no Filtro</div>
    <div class="stats-grid">
      ${miniGeneralCard('Média EA Elenco', adv.avg_ea || 0, 'green')}
      ${miniGeneralCard('Média Sofi', adv.avg_sofi || 0, 'green')}
      ${miniGeneralCard('Jogadores/Jogo', adv.avg_players || 0)}
      ${miniGeneralCard('Chutes Totais', adv.total_shots || 0)}
      ${miniGeneralCard('Pass% Médio', (adv.avg_pass_pct || 0) + '%')}
      ${miniGeneralCard('Des% Médio', (adv.avg_tackle_pct || 0) + '%')}
      ${miniGeneralCard('Desarmes', adv.tackles_made || 0)}
      ${miniGeneralCard('Defesas', adv.saves || 0)}
      ${miniGeneralCard('MOMs', adv.moms || 0)}
      ${miniGeneralCard('Vermelhos', adv.red_cards || 0, adv.red_cards ? 'red' : '')}
      ${miniGeneralCard('Jogos 3+ Gols', adv.games_3gf || 0, 'green')}
      ${miniGeneralCard('Sofreu 3+', adv.games_3ga || 0, adv.games_3ga ? 'red' : '')}
      ${miniGeneralCard('Melhor Ataque', adv.best_attack || 0, 'green')}
      ${miniGeneralCard('Pior Defesa', adv.worst_defense || 0, adv.worst_defense >= 3 ? 'red' : '')}
      ${miniGeneralCard('Jogos sem Marcar', adv.scoreless_games || 0, adv.scoreless_games ? 'yellow' : '')}
      ${miniGeneralCard('Sofreu Gol', adv.conceded_games || 0)}
    </div>
  `;
  
  // MVP calculado somente pelas partidas do clube/filtro atual
  const m = playersInClub.length ? [...playersInClub].sort((a,b) => {
    const scoreA = Number(a.mom || 0) * 25 + Number(a.rating || 0) * 10 + Number(a.goals || 0) * 1.5 + Number(a.assists || 0);
    const scoreB = Number(b.mom || 0) * 25 + Number(b.rating || 0) * 10 + Number(b.goals || 0) * 1.5 + Number(b.assists || 0);
    return scoreB - scoreA;
  })[0] : null;
  if (m) {
    html += `
      <div class="section-title">🏆 MVP do Clube no Filtro</div>
      <div class="mvp-card">
        <div class="mvp-badge">M.V.P.</div>
        <div class="mvp-rating">${m.rating}</div>
        <div class="mvp-info">
          <div class="mvp-name">${m.name}</div>
          <div class="mvp-meta">${m.position} &middot; ${m.games} jogos no clube/filtro</div>
          <div class="mvp-stats">
            <div class="mvp-stat"><div class="mvp-stat-value">${m.goals}</div><div class="mvp-stat-label">Gols</div></div>
            <div class="mvp-stat"><div class="mvp-stat-value">${m.assists}</div><div class="mvp-stat-label">Assist</div></div>
            <div class="mvp-stat"><div class="mvp-stat-value">${m.mom}</div><div class="mvp-stat-label">MOM</div></div>
            <div class="mvp-stat"><div class="mvp-stat-value">${m.pass_pct}%</div><div class="mvp-stat-label">Pass%</div></div>
          </div>
        </div>
      </div>
    `;
  }
  
  const opponentsForFilter = calcOpponentAvgClient(matches);
  if (opponentsForFilter.length) {
    html += `
      <div class="section-title">📊 Média de Gols por Adversário</div>
      <div class="opponents-list">
    `;
    opponentsForFilter.forEach(o => {
      html += `
        <div class="opp-row">
          <div class="opp-name">${o.opponent}<span class="opp-name-small">${o.games}j</span></div>
          <div class="opp-stats">
            <div class="opp-stat"><span class="opp-stat-val green">${o.avg_gf}</span><span class="opp-stat-label">PRO</span></div>
            <div class="opp-stat"><span class="opp-stat-val red">${o.avg_ga}</span><span class="opp-stat-label">SOF</span></div>
          </div>
        </div>
      `;
    });
    html += '</div>';
  }
  
  // Desempenho por partida
  if (matches.length) {
    html += `
      <div class="section-title">📈 Desempenho por Partida</div>
      <div class="perf-bars">
    `;
    const recent = matches.slice(0, 12).reverse();
    const maxGoals = Math.max(...recent.map(m => m.goals_for + m.goals_against), 5);
    recent.forEach(m => {
      const cls = m.result === 'V' ? 'win' : m.result === 'D' ? 'loss' : 'draw';
      const totalH = ((m.goals_for + m.goals_against) / maxGoals) * 100;
      html += `
        <div class="perf-bar ${cls}">
          <div class="perf-bar-bar" style="height: ${Math.max(totalH, 20)}%;"></div>
          <div class="perf-bar-score">${m.score}</div>
          <div class="perf-bar-date">${m.date.slice(0,5)}</div>
        </div>
      `;
    });
    html += '</div>';
  }
  
  // Últimas partidas com MOM
  html += `
    <div class="section-title">⚔️ Últimas Partidas</div>
    <div class="matches-list">
  `;
  matches.slice(0, 10).forEach(m => {
    html += `
      <div class="match-card" onclick="showMatchDetails('${m.match_id}')">
        <div>
          <div class="match-opp">VS ${m.opponent.toUpperCase()}</div>
          ${m.mom ? `<div class="match-mom">MOM: <strong>${m.mom}</strong> (${m.mom_rating})</div>` : ''}
        </div>
        <div class="match-results">
          <span class="match-badge ${m.result.toLowerCase()}">${m.result}</span>
          <span class="match-score">${m.score}</span>
        </div>
      </div>
    `;
  });
  html += '</div>';
  
  return html;
}

function circle(pct, label) {
  const r = 50;
  const circ = 2 * Math.PI * r;
  const offset = circ - (pct / 100) * circ;
  return `
    <div class="circle-card">
      <div class="circle-svg">
        <svg viewBox="0 0 130 130" width="130" height="130">
          <circle class="circle-bg" cx="65" cy="65" r="${r}"></circle>
          <circle class="circle-progress" cx="65" cy="65" r="${r}"
            stroke-dasharray="${circ}" stroke-dashoffset="${offset}"></circle>
        </svg>
        <div class="circle-text">${pct}%</div>
      </div>
      <div class="circle-label">${label}</div>
    </div>
  `;
}

function fmtStat(value, suffix = '') {
  if (value === null || value === undefined || value === '' || Number.isNaN(value)) return 'N/D';
  return `${value}${suffix}`;
}

function playerStatLine(label, value, suffix = '') {
  return `<div class="player-stat"><span class="player-stat-label">${label}</span><span class="player-stat-val">${fmtStat(value, suffix)}</span></div>`;
}

function normalizePlayerLookup(value) {
  return String(value || '').trim().toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-z0-9_ -]/g, '').replace(/\s+/g, ' ');
}

function findPlayerByTypedName(name, players) {
  const q = normalizePlayerLookup(name);
  if (!q) return null;
  const list = players || [];
  return list.find(p => normalizePlayerLookup(p.name) === q)
    || list.find(p => normalizePlayerLookup(p.name).replace(/\s+/g, '') === q.replace(/\s+/g, ''))
    || list.find(p => normalizePlayerLookup(p.name).includes(q) || q.includes(normalizePlayerLookup(p.name)));
}

function currentMyScoutName() {
  return (AUTH_USER && !isAdmin() ? (AUTH_USER.usuario || AUTH_USER.nome) : '') || localStorage.getItem('scout_my_player_name') || (AUTH_USER && (AUTH_USER.usuario || AUTH_USER.nome)) || '';
}

function saveMyScoutName(ev) {
  ev.preventDefault();
  const input = document.getElementById('myScoutName');
  const name = (input && input.value ? input.value : '').trim();
  if (!name) return;
  localStorage.setItem('scout_my_player_name', name);
  renderTab();
}

function clearMyScoutName() {
  localStorage.removeItem('scout_my_player_name');
  renderTab();
}

function renderMyScoutProfileEditor(name) {
  const id = cssSafeId(name || 'meu-scout');
  const profile = profileForPlayer(name);
  const selected = (profile.playstyles || []).map(normalizePlaystyleName);
  return `
    <div class="section-title" style="margin-top:20px;">Meu cadastro de posi&ccedil;&atilde;o, arqu&eacute;tipo e PlayStyles</div>
    <div class="agenda-form my-scout-profile-editor" style="grid-template-columns: repeat(5, minmax(0,1fr)); align-items:end;">
      <select id="my-pos-${id}" style="grid-column:span 1;">${manualPositionSelectOptions(profile.manual_position || '')}</select>
      <select id="my-arch-${id}" style="grid-column:span 1;">${archetypeSelectOptions(profile.archetype || '')}</select>
      <select id="my-ps-1-${id}" style="grid-column:span 1;">${playstyleSelectOptions(selected[0] || '')}</select>
      <select id="my-ps-2-${id}" style="grid-column:span 1;">${playstyleSelectOptions(selected[1] || '')}</select>
      <select id="my-ps-3-${id}" style="grid-column:span 1;">${playstyleSelectOptions(selected[2] || '')}</select>
      <div style="grid-column:1/-1;display:flex;gap:8px;align-items:center;justify-content:flex-end;">
        <span id="my-prof-status-${id}" style="display:none;color:var(--green);font-size:12px;font-weight:700;letter-spacing:1px;">Salvo</span>
        <button id="my-prof-save-${id}" type="button" class="btn-primary" style="padding:9px 16px;" onclick="saveMyScoutProfile('${name.replace(/'/g, "\\'")}')">Salvar meu cadastro</button>
      </div>
    </div>
  `;
}

async function saveMyScoutProfile(name) {
  const id = cssSafeId(name || 'meu-scout');
  const profile = profileForPlayer(name);
  const manualPosition = document.getElementById('my-pos-' + id)?.value || '';
  const arch = normalizeArchetypeName(document.getElementById('my-arch-' + id)?.value || '');
  const playstyles = [1,2,3].map(i => normalizePlaystyleName(document.getElementById(`my-ps-${i}-` + id)?.value || '')).filter(Boolean);
  const btn = document.getElementById('my-prof-save-' + id);
  const status = document.getElementById('my-prof-status-' + id);
  const old = btn ? btn.textContent : '';
  try {
    if (btn) { btn.disabled = true; btn.textContent = 'Salvando...'; }
    await savePlayerProfile(name, manualPosition, arch, profile.notes || '', playstyles);
    if (status) { status.textContent = 'Dados salvos'; status.style.display = 'inline'; }
    if (btn) btn.textContent = 'Salvo!';
    setTimeout(() => { if (btn) { btn.disabled = false; btn.textContent = old || 'Salvar meu cadastro'; } if (status) status.style.display = 'none'; renderTab(); }, 900);
  } catch (e) {
    if (btn) { btn.disabled = false; btn.textContent = old || 'Salvar meu cadastro'; }
    alert(e.message || 'Erro ao salvar cadastro');
  }
}


function renderMeuScout() {
  const players = scopedPlayers();
  const rosterPlayers = playerRosterOptions();
  const savedName = currentMyScoutName();
  const filteredFound = findPlayerByTypedName(savedName, players);
  const rosterFound = findPlayerByTypedName(savedName, rosterPlayers);
  const found = filteredFound || emptyPlayerForCurrentFilter(rosterFound);
  const options = rosterPlayers.map(p => `<option value="${escapeAttr(p.name)}"></option>`).join('');
  const scopeLabel = currentScopeLabel();
  const scoutControls = isAdmin() ? `
    <form class="agenda-form" onsubmit="saveMyScoutName(event)" style="grid-template-columns: 1fr auto auto auto; align-items:end;">
      <div style="grid-column:auto;">
        <div style="font-size:10px;color:var(--text-2);letter-spacing:2px;text-transform:uppercase;margin-bottom:8px;">Nome no Pro Clubs</div>
        <input id="myScoutName" list="myScoutPlayers" type="text" placeholder="Digite exatamente seu nome no EA FC" value="${escapeAttr(savedName)}">
        <datalist id="myScoutPlayers">${options}</datalist>
      </div>
      <button type="submit" class="btn-primary" style="padding:10px 18px;">Buscar</button>
      <button type="button" class="btn-mini" onclick="clearMyScoutName()">Limpar</button>
      <button type="button" id="myScoutSyncBtn" class="btn-primary" style="padding:10px 18px;" onclick="startSilentSync()">Sincronizar</button>
    </form>` : `
    <div class="agenda-form my-scout-self" style="grid-template-columns: 1fr auto; align-items:center;">
      <div>
        <div style="font-size:10px;color:var(--text-2);letter-spacing:2px;text-transform:uppercase;margin-bottom:6px;">Seu ID FIFA / usu&aacute;rio cadastrado</div>
        <div style="font-size:18px;font-weight:800;color:var(--green);overflow-wrap:anywhere;">${escapeAttr(savedName || '-')}</div>
        <div style="font-size:12px;color:var(--text-2);margin-top:4px;">O Meu Scout busca automaticamente pelo usu&aacute;rio da sua conta.</div>
      </div>
      <button type="button" id="myScoutSyncBtn" class="btn-primary" style="padding:10px 18px;" onclick="startSilentSync()">Sincronizar</button>
    </div>`;

  let html = `
    <div class="section-title">Meu Scout &middot; ${scopeLabel}</div>
    ${scoutControls}
  `;

  if (!savedName) {
    html += `<div class="empty-state" style="padding:40px 20px;"><div class="empty-title">Digite seu nome de jogador</div><div class="empty-text">Use o mesmo nome que aparece no Pro Clubs para abrir seu scout individual.</div></div>`;
    return html;
  }
  if (!found) {
    html += `<div class="empty-state" style="padding:40px 20px;"><div class="empty-title">Jogador nao encontrado no elenco</div><div class="empty-text">Confira se o usuario esta igual ao ID FIFA/Pro Clubs cadastrado no time.</div></div>`;
    return html;
  }

  if (found.no_games_in_filter) {
    html += `<div class="empty-state" style="padding:22px 20px;margin-bottom:16px;"><div class="empty-title">0 partidas neste filtro</div><div class="empty-text">O jogador existe no clube, mas nao apareceu no recorte selecionado. Os numeros abaixo ficam zerados para nao misturar outro periodo.</div></div>`;
  }

  const safeName = found.name.replace(/'/g, "\\'");
  html += `
    <div class="players-grid" style="grid-template-columns:minmax(260px, 420px);">
      <div class="player-card" onclick="showPlayerDetail('${safeName}')">
        <div class="player-rating-big">${found.rating}</div>
        <div class="player-pos"><span class="player-pos-badge">${found.position} &middot; ${found.games}J no filtro</span></div>
        <div class="player-name">${found.name}</div>
        <div style="color:var(--text-2);font-size:11px;text-align:center;margin:4px 0 8px;">Posição cadastrada: <strong style="color:var(--green);">${profileForPlayer(found.name).manual_position || found.position}</strong></div>
        <div style="text-align:center;margin-bottom:10px;">${profilePlaystyleBadges(found.name)}</div>
        <div class="player-stats">
          ${playerStatLine('Sofi', found.sofi_rating)}
          ${playerStatLine('Gols', found.goals)}
          ${playerStatLine('Assist', found.assists)}
          ${playerStatLine('G+A', found.goal_involvements)}
          ${playerStatLine('G/J', found.goals_per_game)}
          ${playerStatLine('A/J', found.assists_per_game)}
          ${playerStatLine('Chutes', found.shots)}
          ${playerStatLine('Chu/J', found.shots_per_game)}
          ${playerStatLine('Part./J', participationPerGame(found))}
          ${playerStatLine('Passes', found.passes_made)}
          ${playerStatLine('Des%', found.tackle_pct, '%')}
          ${playerStatLine('Desarmes', found.tackles_made)}
          ${playerStatLine('Defesas', found.saves)}
          ${playerStatLine('SG', found.clean_sheet)}
          ${playerStatLine('MOM', found.mom)}
          ${playerStatLine('V/E/D', `${found.wins}/${found.draws}/${found.losses}`)}
          ${playerStatLine('Win%', found.win_rate, '%')}
          ${playerStatLine('Verm.', found.reds)}
        </div>
        <button class="btn-primary" style="width:100%;margin-top:14px;padding:10px 16px;" onclick="event.stopPropagation();showPlayerDetail('${safeName}')">Abrir análise completa</button>
      </div>
    </div>
    ${renderMyScoutProfileEditor(found.name)}
  `;
  return html;
}
function renderJogadores() {
  const players = scopedPlayers();
  if (!players.length) {
    return '<div class="empty-state">Nenhum jogador encontrado neste filtro</div>';
  }
  const scopeLabel = currentScopeLabel();
  let html = `<div class="section-title">Jogadores &middot; ${scopeLabel}</div><div class="players-grid">`;
  players.forEach(p => {
    html += `
      <div class="player-card" onclick="showPlayerDetail('${p.name.replace(/'/g, "\\'")}')">
        <div class="player-rating-big">${p.rating}</div>
        <div class="player-pos">
          <span class="player-pos-badge">${p.position} &middot; ${p.games}J no filtro &middot; ${p.position_source || 'auto'}</span>
        </div>
        <div class="player-name">${p.name}</div>
        <div class="player-stats">
          ${playerStatLine('Sofi', p.sofi_rating)}
          ${playerStatLine('Gols', p.goals)}
          ${playerStatLine('Assist', p.assists)}
          ${playerStatLine('G+A', p.goal_involvements)}
          ${playerStatLine('G/J', p.goals_per_game)}
          ${playerStatLine('A/J', p.assists_per_game)}
          ${playerStatLine('Chutes', p.shots)}
          ${playerStatLine('Chu/J', p.shots_per_game)}
          ${playerStatLine('Part./J', participationPerGame(p))}
          ${playerStatLine('Passes', p.passes_made)}
          ${playerStatLine('Des%', p.tackle_pct, '%')}
          ${playerStatLine('Desarmes', p.tackles_made)}
          ${playerStatLine('Defesas', p.saves)}
          ${playerStatLine('SG', p.clean_sheet)}
          ${playerStatLine('MOM', p.mom)}
          ${playerStatLine('V/E/D', `${p.wins}/${p.draws}/${p.losses}`)}
          ${playerStatLine('Win%', p.win_rate, '%')}
          ${playerStatLine('Verm.', p.reds)}
        </div>
      </div>
    `;
  });
  html += '</div>';
  return html;
}

function marketMetricCard(label, value) {
  return `<div class="analytics-card"><div class="v">${escapeAttr(value ?? '-')}</div><div class="l">${label}</div></div>`;
}

function marketDecisionText(data) {
  const t = data && data.totals ? data.totals : {};
  const games = Number(t.games || t.member_games || 0);
  const rating = Number(t.avg_sofi || t.avg_rating || 0);
  const ga = Number(t.goal_involvements || 0);
  const gaPerGame = games ? +(ga / Math.max(games, 1)).toFixed(2) : 0;
  const red = Number(t.reds || 0);
  const parts = [];
  if (!games) parts.push('Pouca amostra de partidas salvas. Use como indicio inicial, nao como decisao final.');
  else if (games < 10) parts.push(`Amostra curta: ${games} jogos salvos. Vale observar mais antes de fechar.`);
  else parts.push(`Boa amostra: ${games} jogos salvos no banco.`);
  if (rating >= 7.5) parts.push(`Nota forte (${rating}). Perfil acima da media.`);
  else if (rating >= 6.8) parts.push(`Nota ok (${rating}). Pode ser util dependendo da posicao.`);
  else if (rating > 0) parts.push(`Nota baixa/media (${rating}). Contratacao pede cuidado.`);
  if (gaPerGame >= 0.8) parts.push(`Participa muito de gols: ${gaPerGame} G+A por jogo.`);
  else if (gaPerGame > 0) parts.push(`Impacto ofensivo: ${gaPerGame} G+A por jogo.`);
  if (red) parts.push(`Alerta disciplinar: ${red} vermelho(s).`);
  return parts.join(' ');
}

function renderMarketResult(data) {
  if (!data || !data.totals) return '';
  const t = data.totals || {};
  const clubs = data.clubs || [];
  const recent = data.recent_matches || [];
  return `
    <div class="market-player-head">
      <div>
        <div class="market-player-name">${escapeAttr(data.player_name || data.query || 'Jogador')}</div>
        <div class="market-player-meta">Fonte: ${escapeAttr(data.source === 'ea_api' ? 'EA ao vivo' : data.source || 'banco')} &middot; ${escapeAttr(clubs.length)} clube(s) encontrados &middot; posi&ccedil;&atilde;o mais comum: ${escapeAttr(t.position || '-')}</div>
      </div>
    </div>
    <div class="market-decision">${escapeAttr(marketDecisionText(data))}</div>
    <div class="analytics-cards" style="margin-bottom:16px;">
      ${marketMetricCard('Jogos salvos', t.games || 0)}
      ${marketMetricCard('Jogos carreira EA', t.member_games || 0)}
      ${marketMetricCard('M&eacute;dia Sofi', t.avg_sofi || '-')}
      ${marketMetricCard('M&eacute;dia EA', t.avg_rating || '-')}
      ${marketMetricCard('Gols', t.goals || 0)}
      ${marketMetricCard('Assist', t.assists || 0)}
      ${marketMetricCard('G+A', t.goal_involvements || 0)}
      ${marketMetricCard('Chutes', t.shots || 0)}
      ${marketMetricCard('MOM', t.moms || 0)}
      ${marketMetricCard('Win', (t.win_rate || 0) + '%')}
    </div>
    <div class="section-title">Carreira por clube</div>
    <div class="opponent-table-wrap">
      <table class="opponent-table market-table">
        <thead><tr><th>Clube</th><th>Jogos</th><th>EA carreira</th><th>Pos</th><th>Sofi</th><th>EA</th><th>G</th><th>A</th><th>G+A</th><th>Chutes</th><th>Passe%</th><th>Des%</th><th>Des</th><th>Def</th><th>SG</th><th>MOM</th><th>Verm</th><th>V/E/D</th><th>Win</th><th>&Uacute;ltimo</th></tr></thead>
        <tbody>
          ${clubs.map(c => `
            <tr>
              <td data-label="Clube"><button type="button" class="market-club-link" data-club="${escapeAttr(c.club_id)}" onclick="showMarketClubHistory(this.dataset.club)">${escapeAttr(c.club_name || c.club_id || '-')}</button></td>
              <td data-label="Jogos">${escapeAttr(c.games || 0)}</td>
              <td data-label="EA carreira">${escapeAttr(c.member_games || 0)}</td>
              <td data-label="Pos">${escapeAttr(c.position || '-')}</td>
              <td data-label="Sofi"><span class="sofi">${escapeAttr(c.avg_sofi || '-')}</span></td>
              <td data-label="EA">${escapeAttr(c.avg_rating || '-')}</td>
              <td data-label="G">${escapeAttr(c.goals || 0)}</td>
              <td data-label="A">${escapeAttr(c.assists || 0)}</td>
              <td data-label="G+A">${escapeAttr(c.goal_involvements || 0)}</td>
              <td data-label="Chutes">${escapeAttr(c.shots || 0)} <span style="color:var(--text-2);">(${escapeAttr(c.shots_per_game || 0)}/j)</span></td>
              <td data-label="Passe%">${escapeAttr(c.pass_pct || 0)}%</td>
              <td data-label="Des%">${escapeAttr(c.tackle_pct || 0)}%</td>
              <td data-label="Des">${escapeAttr(c.tackles_made || 0)}</td>
              <td data-label="Def">${escapeAttr(c.saves || 0)}</td>
              <td data-label="SG">${escapeAttr(c.clean_sheets || 0)}</td>
              <td data-label="MOM">${escapeAttr(c.moms || 0)}</td>
              <td data-label="Verm">${escapeAttr(c.reds || 0)}</td>
              <td data-label="V/E/D">${escapeAttr(c.wins || 0)} / ${escapeAttr(c.draws || 0)} / ${escapeAttr(c.losses || 0)}</td>
              <td data-label="Win">${escapeAttr(c.win_rate || 0)}%</td>
              <td data-label="&Uacute;ltimo">${escapeAttr(c.last_date || '-')}</td>
            </tr>
          `).join('')}
        </tbody>
      </table>
    </div>
    <div class="section-title" style="margin-top:18px;">&Uacute;ltimas atua&ccedil;&otilde;es encontradas</div>
    <div class="opponent-table-wrap">
      <table class="opponent-table">
        <thead><tr><th>Data</th><th>Clube</th><th>Advers&aacute;rio</th><th>Placar</th><th>Resultado</th><th>Pos</th><th>Sofi</th><th>EA</th><th>G</th><th>A</th><th>Chutes</th><th>Passe%</th><th>Des%</th></tr></thead>
        <tbody>
          ${recent.slice(0, 25).map(h => `
            <tr>
              <td data-label="Data">${escapeAttr(h.date || '-')} ${escapeAttr(h.time || '')}</td>
              <td data-label="Clube">${escapeAttr(h.club_name || '-')}</td>
              <td data-label="Advers&aacute;rio">${escapeAttr(h.opponent || '-')}</td>
              <td data-label="Placar">${escapeAttr(h.score || '-')}</td>
              <td data-label="Resultado"><span class="vs-tag ${String(h.result || '').toLowerCase()}">${escapeAttr(h.result || '-')}</span></td>
              <td data-label="Pos">${escapeAttr(h.position || '-')}</td>
              <td data-label="Sofi"><span class="sofi">${escapeAttr(h.sofi_rating || '-')}</span></td>
              <td data-label="EA">${escapeAttr(h.rating || '-')}</td>
              <td data-label="G">${escapeAttr(h.goals || 0)}</td>
              <td data-label="A">${escapeAttr(h.assists || 0)}</td>
              <td data-label="Chutes">${escapeAttr(h.shots || 0)}</td>
              <td data-label="Passe%">${escapeAttr(h.pass_pct || 0)}%</td>
              <td data-label="Des%">${escapeAttr(h.tackle_pct || 0)}%</td>
            </tr>
          `).join('') || '<tr><td colspan="13">Sem atua&ccedil;&otilde;es detalhadas salvas.</td></tr>'}
        </tbody>
      </table>
    </div>
  `;
}

function renderAnaliseMercado() {
  return `
    <div class="section-title">An&aacute;lise Mercado</div>
    <div style="color:var(--text-2);font-size:12px;line-height:1.5;margin-bottom:12px;">Digite o usu&aacute;rio/ID EA. Se o jogador n&atilde;o estiver no banco, informe tamb&eacute;m o clube atual para buscar dados ao vivo na EA.</div>
    <div class="market-search">
      <input id="marketPlayerInput" type="search" placeholder="Usu&aacute;rio / ID EA do jogador" onkeydown="if(event.key==='Enter') analyzeMarketPlayer()">
      <input id="marketClubInput" type="search" placeholder="Clube atual (opcional para EA ao vivo)" onkeydown="if(event.key==='Enter') analyzeMarketPlayer()">
      <button type="button" class="btn-primary" id="marketSearchBtn" onclick="analyzeMarketPlayer()">Analisar</button>
    </div>
    <div id="marketStatus" style="color:var(--text-2);font-size:12px;margin-bottom:10px;"></div>
    <div id="marketResults">${MARKET_ANALYSIS ? renderMarketResult(MARKET_ANALYSIS) : '<div class="empty-state" style="padding:44px 20px;"><div class="empty-text">Nenhum jogador analisado ainda.</div></div>'}</div>
  `;
}

async function analyzeMarketPlayer() {
  const input = document.getElementById('marketPlayerInput');
  const status = document.getElementById('marketStatus');
  const btn = document.getElementById('marketSearchBtn');
  const target = document.getElementById('marketResults');
  const name = (input && input.value ? input.value : '').trim();
  const club = (document.getElementById('marketClubInput')?.value || '').trim();
  if (!name || name.length < 2) {
    if (status) status.textContent = 'Informe pelo menos 2 caracteres do usuario.';
    return;
  }
  try {
    if (btn) { btn.disabled = true; btn.textContent = 'Buscando...'; }
    if (status) status.textContent = club ? 'Buscando no banco; se precisar, consultando a EA ao vivo...' : 'Buscando carreira no banco...';
    const url = '/api/market/player/' + encodeURIComponent(name) + (club ? '?club_name=' + encodeURIComponent(club) + '&platform=auto' : '');
    const r = await authFetch(url);
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || data.message || 'Jogador nao encontrado');
    MARKET_ANALYSIS = data;
    if (target) target.innerHTML = renderMarketResult(data);
    if (status) status.textContent = `${(data.clubs || []).length} clube(s) encontrados para ${data.player_name || name}.`;
  } catch (e) {
    MARKET_ANALYSIS = null;
    if (target) target.innerHTML = `<div class="empty-state" style="padding:44px 20px;"><div class="empty-text">${escapeAttr(e.message || e)}</div></div>`;
    if (status) status.textContent = 'Nao foi possivel montar a analise.';
  } finally {
    if (btn) { btn.disabled = false; btn.textContent = 'Analisar'; }
  }
}

function showMarketClubHistory(clubId) {
  const data = MARKET_ANALYSIS;
  const club = data && (data.clubs || []).find(c => String(c.club_id) === String(clubId));
  if (!club) return;
  const rows = (club.history || []).map((h, idx) => `
    <tr>
      <td data-label="#">${idx + 1}</td>
      <td data-label="Data">${escapeAttr(h.date || '-')} ${escapeAttr(h.time || '')}</td>
      <td data-label="Advers&aacute;rio">${escapeAttr(h.opponent || '-')}</td>
      <td data-label="Tipo">${escapeAttr(h.match_type || '-')}</td>
      <td data-label="Placar">${escapeAttr(h.score || '-')}</td>
      <td data-label="Resultado"><span class="vs-tag ${String(h.result || '').toLowerCase()}">${escapeAttr(h.result || '-')}</span></td>
      <td data-label="Pos">${escapeAttr(h.position || '-')}</td>
      <td data-label="Sofi"><span class="sofi">${escapeAttr(h.sofi_rating || '-')}</span></td>
      <td data-label="EA">${escapeAttr(h.rating || '-')}</td>
      <td data-label="G">${escapeAttr(h.goals || 0)}</td>
      <td data-label="A">${escapeAttr(h.assists || 0)}</td>
      <td data-label="Chutes">${escapeAttr(h.shots || 0)}</td>
      <td data-label="ID">${escapeAttr(h.match_id || '-')}</td>
    </tr>
  `).join('');
  document.getElementById('modalContent').innerHTML = `
    <h2>${escapeAttr(data.player_name || data.query || 'Jogador')} &middot; ${escapeAttr(club.club_name || 'Clube')}</h2>
    <div class="analytics-cards" style="margin:12px 0 16px;">
      ${marketMetricCard('Jogos', club.games || 0)}
      ${marketMetricCard('EA carreira', club.member_games || 0)}
      ${marketMetricCard('Sofi', club.avg_sofi || '-')}
      ${marketMetricCard('Gols', club.goals || 0)}
      ${marketMetricCard('Assist', club.assists || 0)}
      ${marketMetricCard('Win', (club.win_rate || 0) + '%')}
    </div>
    <div class="opponent-table-wrap">
      <table class="opponent-table market-table">
        <thead><tr><th>#</th><th>Data</th><th>Advers&aacute;rio</th><th>Tipo</th><th>Placar</th><th>Resultado</th><th>Pos</th><th>Sofi</th><th>EA</th><th>G</th><th>A</th><th>Chutes</th><th>ID</th></tr></thead>
        <tbody>${rows || '<tr><td colspan="13">Sem jogos detalhados salvos para este clube.</td></tr>'}</tbody>
      </table>
    </div>
  `;
  document.getElementById('modal').classList.add('active');
}


function localTodayKey() {
  const d = new Date();
  const pad = n => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth()+1)}-${pad(d.getDate())}`;
}

function currentUserMatchesPlayer(name) {
  return [AUTH_USER?.usuario, AUTH_USER?.nome].some(v => samePlayerName(v, name));
}

async function setPlayerAvailability(name, value) {
  const profile = profileForPlayer(name) || {};
  try {
    await savePlayerProfile(
      name, profile.manual_position || '', profile.archetype || '', profile.notes || '',
      profile.playstyles || [], !!(profile.ignored || profile.is_ignored), !!value, localTodayKey()
    );
    renderTab();
  } catch (e) {
    alert(e.message || 'Erro ao salvar disponibilidade');
  }
}

function renderFrequencia() {
  const today = localTodayKey();
  const now = new Date();
  const monthStart = new Date(now.getFullYear(), now.getMonth(), 1).getTime() / 1000;
  const monthEnd = new Date(now.getFullYear(), now.getMonth() + 1, 1).getTime() / 1000;
  const monthMatches = (DATA.matches || []).filter(m => {
    const ts = Number(m.timestamp || m.match_timestamp || 0);
    return ts >= monthStart && ts < monthEnd && !isIgnoredMatch(m);
  });
  const clubGames = monthMatches.length;
  const frequency = filterActivePlayers(computePlayersForMatches(monthMatches))
    .map(p => ({...p, frequency_pct: clubGames ? (Number(p.games || 0) / clubGames) * 100 : 0}))
    .sort((a,b) => Number(b.games || 0) - Number(a.games || 0) || String(a.name).localeCompare(String(b.name)));
  const allPlayers = filterActivePlayers(playersFromMemberTotals());
  const availabilityRows = allPlayers.map(p => {
    const profile = profileForPlayer(p.name) || {};
    const current = profile.availability_date === today ? profile.availability_today : null;
    const canEdit = isAdmin() || currentUserMatchesPlayer(p.name);
    const status = current === true ? '<span class="badge-win">Vai jogar</span>' : current === false ? '<span class="badge-loss">Não vai</span>' : '<span class="tag">Não respondeu</span>';
    const actions = canEdit ? `<button class="btn-mini" onclick="setPlayerAvailability('${p.name.replace(/'/g, "\\'")}', true)">Vou jogar</button><button class="btn-mini" onclick="setPlayerAvailability('${p.name.replace(/'/g, "\\'")}', false)">Não vou</button>` : '';
    return `<div class="ranking-row"><div class="ranking-pos">${current === true ? '&#10003;' : current === false ? '&times;' : '?'}</div><div class="ranking-main"><div class="ranking-name">${escapeAttr(p.name)}</div><div class="ranking-meta">${escapeAttr(p.position || '-')} &middot; ${status}</div></div><div style="display:flex;gap:6px;flex-wrap:wrap;justify-content:flex-end;">${actions}</div></div>`;
  }).join('');
  const frequencyRows = frequency.map((p,idx) => `<div class="ranking-row" onclick="showPlayerDetail('${p.name.replace(/'/g, "\\'")}')"><div class="ranking-pos ${idx < 3 ? ['top1','top2','top3'][idx] : ''}">${idx+1}</div><div class="ranking-main"><div class="ranking-name">${escapeAttr(p.name)}</div><div class="ranking-meta">${escapeAttr(p.position || '-')} &middot; clube jogou ${clubGames}</div></div><div class="ranking-value">${p.games} <span style="font-size:12px;color:var(--text-2);">(${p.frequency_pct.toFixed(1)}%)</span></div></div>`).join('');
  return `<div class="section-title">Frequência e disponibilidade</div>
    <div class="rankings-grid">
      <div class="ranking-card"><div class="ranking-title">Disponibilidade de hoje &middot; ${today.split('-').reverse().join('/')}</div><div class="ranking-list">${availabilityRows || '<div class="empty-state">Sem jogadores ativos</div>'}</div></div>
      <div class="ranking-card"><div class="ranking-title">Mais partidas no mês</div><div style="color:var(--text-2);font-size:12px;margin-bottom:10px;">Percentual sobre as ${clubGames} partidas salvas do clube neste mês.</div><div class="ranking-list">${frequencyRows || '<div class="empty-state">Nenhuma partida neste mês</div>'}</div></div>
    </div>`;
}

function renderRankings() {
  const matches = playerStatMatches();
  const players = eligibleRankingPlayers(filterActivePlayers(computePlayersForMatches(matches)));
  const minGames = effectiveMinGamesForScope();
  const typeLabel = matchTypeLabelText();
  const periodLabel = periodLabelText();
  const statusLabel = statusLabelText();

  if (!players.length) {
    return `<div class="empty-state">Nenhum jogador com pelo menos ${minGames} partidas salvas no clube inteiro para este ranking</div>`;
  }

  const rankValue = (p, key) => {
    if (key === 'rating') return Number(p.rating || 0);
    if (key === 'goals') return Number(p.goals || 0);
    if (key === 'goals_per_game') return Number(p.goals_per_game || 0);
    if (key === 'assists') return Number(p.assists || 0);
    if (key === 'assists_per_game') return Number(p.assists_per_game || 0);
    if (key === 'pass_pct') return Number(p.pass_pct || 0);
    if (key === 'tackle_pct') return Number(p.tackle_pct || 0);
    if (key === 'tackles_made') return Number(p.tackles_made || 0);
    if (key === 'tackles_per_game') return Number(p.tackles_per_game || 0);
    if (key === 'interceptions') return Number(p.interceptions || 0);
    if (key === 'interceptions_per_game') return Number(p.interceptions_per_game || 0);
    if (key === 'goal_involvements_per_game') return Number(p.goal_involvements_per_game || 0);
    if (key === 'shot_conversion_pct') return Number(p.shot_conversion_pct || 0);
    if (key === 'saves_per_game') return Number(p.saves_per_game || 0);
    if (key === 'mom_per_game') return Number(p.mom_per_game || 0);
    if (key === 'win_rate') return Number(p.win_rate || 0);
    if (key === 'unbeaten_rate') return Number(p.unbeaten_rate || 0);
    if (key === 'points_per_game') return Number(p.points_per_game || 0);
    if (key === 'regularity_pct') return Number(p.regularity_pct || 0);
    if (key === 'mom') return Number(p.mom || 0);
    if (['goals_per90','goal_involvements_per90','shots_per90','tackles_per90','saves_per90','clean_sheet_gk_rate','minutes_per_game','ea_score_per_game','pro_overall'].includes(key)) return Number(p[key] || 0);
    return 0;
  };

  const formatRankValue = (value, suffix='') => {
    const n = Number(value || 0);
    if (!Number.isFinite(n)) return '0' + suffix;
    const rounded = Math.abs(n % 1) > 0
      ? n.toFixed(n >= 10 ? 1 : 2).replace(/\.00$/, '').replace(/\.0$/, '')
      : String(n);
    return rounded + suffix;
  };

  const podiumIcon = (idx) => String(idx + 1);
  const podiumClass = (idx) => idx === 0 ? 'top1' : idx === 1 ? 'top2' : idx === 2 ? 'top3' : '';

  const topList = (title, icon, key, suffix='', requirePositive=false, metaValue=null) => {
    const rows = players
      .map(p => ({...p, _rank_value: rankValue(p, key), _club_games: clubGamesForPlayer(p.name)}))
      .filter(p => requirePositive ? p._rank_value > 0 : p._rank_value >= 0)
      .sort((a,b) => (b._rank_value - a._rank_value) || Number(b.games || 0) - Number(a.games || 0) || Number(b._club_games || 0) - Number(a._club_games || 0))
      .slice(0, 5);
    return `
      <div class="ranking-card">
        <div class="ranking-title"><span class="ranking-title-icon">${icon}</span>${title}</div>
        <div class="ranking-list">
          ${rows.map((p, idx) => `
            <div class="ranking-row" onclick="showPlayerDetail('${p.name.replace(/'/g, "\'")}')">
              <div class="ranking-pos ${podiumClass(idx)}">${podiumIcon(idx)}</div>
              <div class="ranking-main">
                <div class="ranking-name">${p.name}</div>
                <div class="ranking-meta">${p.position || '-'} &middot; ${p.games || 0} jogos no filtro${metaValue ? ' &middot; ' + metaValue(p) : ''}</div>
              </div>
              <div class="ranking-value">${formatRankValue(p._rank_value, suffix)}</div>
            </div>
          `).join('') || '<div class="empty-state" style="padding:24px 10px;">Sem dados neste filtro</div>'}
        </div>
      </div>`;
  };

  const metricOptions = [
    ['rating','Nota EA'], ['goals','Gols totais'], ['goals_per_game','Gols/J'], ['assists','Assistências totais'], ['assists_per_game','Assistências/J'],
    ['goal_involvements_per_game','Participações/J'],
    ['tackles_per_game','Desarmes/J'], ['shot_conversion_pct','Conversão'],
    ['saves_per_game','Defesas/J'], ['pass_pct','Passes certos'], ['mom_per_game','MOM/J'],
    ['win_rate','Vitórias%'], ['unbeaten_rate','Invencibilidade%'], ['points_per_game','Pontos/J'], ['regularity_pct','Regularidade%'],
    ['goals_per90','Gols/90'], ['goal_involvements_per90','G+A/90'], ['shots_per90','Chutes/90'], ['tackles_per90','Desarmes/90'],
    ['saves_per90','Defesas/90 (GK)'], ['clean_sheet_gk_rate','Sem sofrer% (GK)'], ['minutes_per_game','Minutos/J'],
    ['ea_score_per_game','Score EA/J'], ['pro_overall','Overall do pro']
  ];
  const positionOptions = [['TODOS','Todas'],['GK','Goleiros'],['DEF','Defensores'],['MID','Meias'],['FWD','Atacantes']];
  const positionPlayers = players.filter(p => RANK_POSITION === 'TODOS' || normalizePlayerFamily(p.position_family || p.position) === RANK_POSITION);
  const selectedMetric = metricOptions.find(x => x[0] === RANK_METRIC) || metricOptions[0];
  const positionRanking = () => {
    const suffix = ['shot_conversion_pct','pass_pct','win_rate','unbeaten_rate','regularity_pct','clean_sheet_gk_rate'].includes(selectedMetric[0]) ? '%' : '';
    const rows = positionPlayers.slice().sort((a,b) => rankValue(b, selectedMetric[0]) - rankValue(a, selectedMetric[0])).slice(0, 10);
    return `<div class="ranking-card" style="grid-column:1/-1;">
      <div class="ranking-title"><span class="ranking-title-icon">&#9881;</span>Ranking configurável por posição</div>
      <div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:12px;">
        <select onchange="setRankPosition(this.value)">${positionOptions.map(x => `<option value="${x[0]}" ${RANK_POSITION===x[0]?'selected':''}>${x[1]}</option>`).join('')}</select>
        <select onchange="setRankMetric(this.value)">${metricOptions.map(x => `<option value="${x[0]}" ${selectedMetric[0]===x[0]?'selected':''}>${x[1]}</option>`).join('')}</select>
      </div>
      <div class="ranking-list">${rows.map((p,idx) => `<div class="ranking-row" onclick="showPlayerDetail('${p.name.replace(/'/g, "\\'")}')"><div class="ranking-pos ${podiumClass(idx)}">${podiumIcon(idx)}</div><div class="ranking-main"><div class="ranking-name">${p.name}</div><div class="ranking-meta">${p.position || '-'} &middot; ${p.games || 0} jogos</div></div><div class="ranking-value">${formatRankValue(rankValue(p, selectedMetric[0]), suffix)}</div></div>`).join('') || '<div class="empty-state">Sem jogadores nesta posição</div>'}</div>
    </div>`;
  };

  const titleRanking = () => {
    const byPlayer = {};
    (TROPHIES || []).forEach(t => {
      const m = trophyMatchById(t.final_match_id);
      const finalPlayers = (m && Array.isArray(m.players_ratings)) ? m.players_ratings : [];
      const seenInFinal = new Set();
      finalPlayers.forEach(pr => {
        const name = String(pr.name || pr.playername || '').trim();
        if (!name) return;
        const key = name.toLowerCase();
        if (seenInFinal.has(key)) return;
        seenInFinal.add(key);
        if (!byPlayer[key]) {
          byPlayer[key] = {
            name,
            position: pr.pos || pr.position || '-',
            titles: 0,
            finals: [],
          };
        }
        byPlayer[key].titles += 1;
        byPlayer[key].finals.push(t.tournament_name || t.name || 'Titulo');
      });
    });

    const rows = Object.values(byPlayer)
      .sort((a,b) => (b.titles - a.titles) || a.name.localeCompare(b.name))
      .slice(0, 11);

    return `
      <div class="ranking-card" style="grid-column:1/-1;">
        <div class="ranking-title"><span class="ranking-title-icon">&#127942;</span>Top 11 Maiores Campe&otilde;es</div>
        <div style="color:var(--text-2);font-size:12px;margin:0 0 12px;line-height:1.5;">
          Ranking calculado pelas finais cadastradas na Galeria de T&iacute;tulos. Cada jogador presente na partida final recebe 1 t&iacute;tulo.
        </div>
        <div class="ranking-list">
          ${rows.map((p, idx) => `
            <div class="ranking-row">
              <div class="ranking-pos ${podiumClass(idx)}">${podiumIcon(idx)}</div>
              <div class="ranking-main">
                <div class="ranking-name">${p.name}</div>
                <div class="ranking-meta">${p.position || '-'} &middot; ${p.finals.slice(0, 3).join(', ')}${p.finals.length > 3 ? ' +' + (p.finals.length - 3) : ''}</div>
              </div>
              <div class="ranking-value">${p.titles}</div>
            </div>
          `).join('') || '<div class="empty-state" style="padding:24px 10px;">Cadastre t&iacute;tulos com jogo da final para gerar este ranking</div>'}
        </div>
      </div>`;
  };

  return `
    <div class="section-title">Rankings &middot; ${typeLabel} &middot; ${periodLabel} &middot; ${statusLabel}</div>
    <div style="color:var(--text-2);font-size:12px;margin-bottom:14px;line-height:1.5;">
      Top 5 calculado pelo filtro atual. Para aparecer, o jogador precisa ter ${minGames}+ partidas no clube inteiro; os n&uacute;meros exibidos s&atilde;o somente do filtro selecionado.
    </div>
    <div class="rankings-grid">
      ${titleRanking()}
      ${positionRanking()}
      ${topList('Top 5 Nota M&eacute;dia EA', '&#9733;', 'rating')}
      ${topList('Top 5 Gols', '&#9917;', 'goals', '', true)}
      ${topList('Top 5 Gols por Jogo', '&#9917;', 'goals_per_game', '', true)}
      ${topList('Top 5 Assist&ecirc;ncias', '&#9673;', 'assists', '', true)}
      ${topList('Top 5 Assist&ecirc;ncias por Jogo', '&#9673;', 'assists_per_game', '', true)}
      ${topList('Top 5 % Passes Certos', '&#10148;', 'pass_pct', '%', true)}
      ${topList('Top 5 Desarmes por Jogo', '&#9635;', 'tackles_per_game', '', true, p => `${formatRankValue(p.tackles_made)} no total`)}
      ${topList('Top 5 Participações em Gol/J', '&#10133;', 'goal_involvements_per_game', '', true)}
      ${topList('Top 5 Conversão de Chutes', '&#127919;', 'shot_conversion_pct', '%', true)}
      ${topList('Top 5 Defesas/J', '&#129351;', 'saves_per_game', '', true)}
      ${topList('Top 5 MOM por Jogo', '&#9819;', 'mom_per_game', '', true)}
      ${topList('Top 5 Vit&oacute;rias com o Jogador', '&#9989;', 'win_rate', '%', true)}
      ${topList('Top 5 Pontos por Jogo', '&#128200;', 'points_per_game', '', true, p => `${formatRankValue(p.unbeaten_rate, '%')} invicto`)}
      ${topList('Top 5 Regularidade', '&#128202;', 'regularity_pct', '%', true, p => `nota EA 7+`)}
    </div>
  `;
}

function setRankPosition(value) {
  RANK_POSITION = value || 'TODOS';
  localStorage.setItem('scout_rank_position', RANK_POSITION);
  RANK_METRIC = localStorage.getItem('scout_rank_metric_' + RANK_POSITION) || 'rating';
  renderTab();
}

function setRankMetric(value) {
  RANK_METRIC = value || 'rating';
  localStorage.setItem('scout_rank_metric_' + RANK_POSITION, RANK_METRIC);
  renderTab();
}

const COMPARE_POSITIONS = [
  {key:'TODAS', label:'TODAS POSI&Ccedil;&Otilde;ES'},
  {key:'GK', label:'GOLEIRO'},
  {key:'DEF', label:'DEFESA'},
  {key:'MID', label:'MEIO'},
  {key:'FWD', label:'ATAQUE'},
];

// Jogadores da comparacao: so conta os jogos em que o jogador atuou na posicao escolhida.
function comparePlayers() {
  if (COMPARE_POSITION === 'TODAS') return scopedPlayers();
  const matches = playerStatMatches().map(m => ({
    ...m,
    players_ratings: (m.players_ratings || []).filter(pr => normalizePlayerFamily(pr.pos || pr.position) === COMPARE_POSITION)
  }));
  return filterActivePlayers(computePlayersForMatches(matches));
}

function setComparePosition(pos) {
  COMPARE_POSITION = pos || 'TODAS';
  renderTab();
}

function renderComparar() {
  const players = comparePlayers();
  const posFilter = `
    <div class="period-filter" style="margin:0 0 12px 0;">
      ${COMPARE_POSITIONS.map(p => `<div class="period ${COMPARE_POSITION===p.key?'active':''}" onclick="setComparePosition('${p.key}')">${p.label}</div>`).join('')}
    </div>`;
  if (!players.length) {
    return posFilter + '<div class="empty-state">Nenhum jogador com jogos nessa posi&ccedil;&atilde;o neste filtro</div>';
  }
  const opts = players.map(p =>
    `<option value="${p.name}">${p.name} &middot; ${p.position} &middot; ${p.rating}</option>`
  ).join('');
  if (!players.some(p => p.name === COMPARE_A)) COMPARE_A = players[0]?.name || null;
  if (!players.some(p => p.name === COMPARE_B)) COMPARE_B = players[1]?.name || players[0]?.name || null;
  const p1 = COMPARE_A || players[0]?.name;
  const p2 = COMPARE_B || players[1]?.name || players[0]?.name;
  const sel = (val) => opts.replace(`value="${val}"`, `value="${val}" selected`);

  return posFilter + `
    <div class="compare-grid">
      <div class="compare-pick">
        <select onchange="setCompare('A', this.value)">${sel(p1)}</select>
        <div id="cmp-a-card"></div>
      </div>
      <div class="compare-pick">
        <select onchange="setCompare('B', this.value)">${sel(p2)}</select>
        <div id="cmp-b-card"></div>
      </div>
    </div>
    <div id="cmp-bars"></div>
    <div style="display:flex;justify-content:center;margin-top:16px;">
      <button class="btn-primary" onclick="analyzePlayerComparison()">&#129302; Analisar compara&ccedil;&atilde;o com IA</button>
    </div>
  `;
}

function setCompare(side, name) {
  if (side === 'A') COMPARE_A = name; else COMPARE_B = name;
  renderCompareBars();
}

async function analyzePlayerComparison() {
  if (!COMPARE_A || !COMPARE_B) return alert('Selecione dois jogadores');
  if (COMPARE_A === COMPARE_B) return alert('Selecione jogadores diferentes');
  const mc = document.getElementById('modalContent');
  mc.innerHTML = `<div class="loading"><div class="spinner"></div> Comparando ${escapeAttr(COMPARE_A)} e ${escapeAttr(COMPARE_B)} com IA...</div>`;
  document.getElementById('modal').classList.add('active');
  try {
    const params = new URLSearchParams({
      player_a: COMPARE_A,
      player_b: COMPARE_B,
      match_type: CURRENT_MATCH_TYPE,
      period: CURRENT_PERIOD,
      match_status: CURRENT_MATCH_STATUS,
      edition: CURRENT_EDITION,
      position: COMPARE_POSITION,
    });
    const r = await authFetch('/api/ai/compare-players?' + params.toString(), {method:'POST'});
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao comparar jogadores');
    mc.innerHTML = `
      <h2>Compara&ccedil;&atilde;o IA</h2>
      <div style="color:var(--text-2);font-size:12px;margin-bottom:14px;">${escapeAttr(COMPARE_A)} vs ${escapeAttr(COMPARE_B)} &middot; ${escapeAttr(currentScopeLabel())} &middot; ${data.source === 'openai' ? 'GPT' : 'an&aacute;lise local'}</div>
      <div class="analytics-note">${renderMarkdown(data.analysis || '')}</div>`;
  } catch (e) {
    mc.innerHTML = `<p style="color:var(--red);">Erro: ${escapeAttr(e.message || e)}</p>`;
  }
}

function renderCompareBars() {
  if (CURRENT_TAB !== 'comparar') return;
  const players = comparePlayers();
  if (!players.some(p => p.name === COMPARE_A)) COMPARE_A = players[0]?.name || null;
  if (!players.some(p => p.name === COMPARE_B)) COMPARE_B = players[1]?.name || players[0]?.name || null;
  const a0 = players.find(p => p.name === COMPARE_A) || players[0];
  const b0 = players.find(p => p.name === COMPARE_B) || players[1] || a0;
  if (!a0 || !b0) return;
  // Frequencia: jogos do jogador / partidas do clube no mesmo filtro (edicao, periodo, tipo, status)
  const clubMatchesInScope = playerStatMatches().length;
  const withFreq = p => ({...p, frequency_pct: clubMatchesInScope ? +((Number(p.games || 0) / clubMatchesInScope) * 100).toFixed(1) : null});
  const a = withFreq(a0);
  const b = withFreq(b0);

  function card(p) {
    return `
      <div style="text-align:center;padding:14px 0;">
        <div style="font-size:38px;font-weight:800;color:var(--green);text-shadow:0 0 18px var(--green-glow);">${p.rating}</div>
        <div style="margin-top:4px;color:var(--text-2);text-transform:uppercase;font-size:10px;letter-spacing:1px;">${COMPARE_POSITION !== 'TODAS' ? COMPARE_POSITION : p.position} &middot; ${p.games}J no filtro</div>
        <div style="font-weight:800;font-size:16px;margin-top:4px;">${p.name}</div>
        ${proProfileLine(p)}
      </div>
    `;
  }
  const ca = document.getElementById('cmp-a-card');
  const cb = document.getElementById('cmp-b-card');
  if (ca) ca.innerHTML = card(a);
  if (cb) cb.innerHTML = card(b);

  const fields = [
    {key:'rating', label:'Nota', max:10},
    {key:'goals', label:'Gols', max: Math.max(a.goals, b.goals, 1)},
    {key:'assists', label:'Assist', max: Math.max(a.assists, b.assists, 1)},
    {key:'pass_pct', label:'Pass%', max:100},
    {key:'passes_made', label:'Passes', max: Math.max(a.passes_made, b.passes_made, 1)},
    {key:'passes_per_game', label:'Passes/J', max: Math.max(a.passes_per_game, b.passes_per_game, 1)},
    {key:'tackles_made', label:'Desarmes', max: Math.max(a.tackles_made, b.tackles_made, 1)},
    {key:'tackles_per_game', label:'Des/J', max: Math.max(a.tackles_per_game, b.tackles_per_game, 1)},
    {key:'shots', label:'Chutes', max: Math.max(a.shots, b.shots, 1)},
    {key:'shot_conversion_pct', label:'Conversão', max:100},
    {key:'shots_per_goal', label:'Finaliz/Gol', max: Math.max(a.shots_per_goal || 0, b.shots_per_goal || 0, 1), lowerBetter:true},
    {key:'mom', label:'MOMs', max: Math.max(a.mom, b.mom, 1)},
    {key:'goals_per_game', label:'Gol/J', max: Math.max(a.goals_per_game, b.goals_per_game, 0.5)},
    {key:'goal_involvements_per_game', label:'G+A/J', max: Math.max(a.goal_involvements_per_game, b.goal_involvements_per_game, 0.5)},
    {key:'saves', label:'Defesas (GK)', max: Math.max(a.saves, b.saves, 1), gkOnly:true},
    {key:'saves_per_game', label:'Def/J (GK)', max: Math.max(a.saves_per_game, b.saves_per_game, 1), gkOnly:true},
    {key:'mom_per_game', label:'MOM/J', max: Math.max(a.mom_per_game, b.mom_per_game, 0.1)},
    {key:'win_rate', label:'Vitórias%', max:100},
    {key:'unbeaten_rate', label:'Invicto%', max:100},
    {key:'points_per_game', label:'Pontos/J', max:3},
    {key:'regularity_pct', label:'Regularid.%', max:100},
    {key:'frequency_pct', label:'Frequ&ecirc;ncia%', max:100, optional:true},
    {key:'goals_conceded_per_game', label:'Gols sofr./J (GK)', max: Math.max(a.goals_conceded_per_game || 0, b.goals_conceded_per_game || 0, 1), gkOnly:true, lowerBetter:true, optional:true},
    {key:'clean_sheet_gk_rate', label:'Sem sofrer% (GK)', max:100, gkOnly:true, optional:true},
    {key:'clean_sheet_def_rate', label:'Sem sofrer% (DEF)', max:100, optional:true},
    {key:'saves_per90', label:'Def/90 (GK)', max: Math.max(a.saves_per90 || 0, b.saves_per90 || 0, 1), gkOnly:true, optional:true},
    {key:'minutes_per_game', label:'Min/J', max:90, optional:true},
    {key:'goal_involvements_per90', label:'G+A/90', max: Math.max(a.goal_involvements_per90 || 0, b.goal_involvements_per90 || 0, 0.5), optional:true},
    {key:'shots_per90', label:'Chutes/90', max: Math.max(a.shots_per90 || 0, b.shots_per90 || 0, 1), optional:true},
    {key:'passes_per90', label:'Passes/90', max: Math.max(a.passes_per90 || 0, b.passes_per90 || 0, 1), optional:true},
    {key:'tackles_per90', label:'Desarmes/90', max: Math.max(a.tackles_per90 || 0, b.tackles_per90 || 0, 1), optional:true},
    {key:'ea_score_per_game', label:'Score EA/J', max: Math.max(a.ea_score_per_game || 0, b.ea_score_per_game || 0, 1), optional:true},
    {key:'idle_pct', label:'Parado/AFK%', max: Math.max(a.idle_pct || 0, b.idle_pct || 0, 1), lowerBetter:true, optional:true},
    {key:'left_early_pct', label:'Saiu antes%', max: Math.max(a.left_early_pct || 0, b.left_early_pct || 0, 1), lowerBetter:true, optional:true},
    {key:'pro_overall', label:'Overall pro', max:99, optional:true},
    {key:'career_win_rate', label:'Vitórias% carreira', max:100, optional:true},
  ];
  let html = '<div class="compare-bars"><div style="font-weight:700;margin-bottom:8px;">Comparativo direto</div>';
  fields.forEach(f => {
    const rawA = a[f.key], rawB = b[f.key];
    const aGkApps = Number(a.position_counts?.GK || 0);
    const bGkApps = Number(b.position_counts?.GK || 0);
    const applicableA = (!f.gkOnly || aGkApps > 0) && (!f.optional || hasStat(rawA));
    const applicableB = (!f.gkOnly || bGkApps > 0) && (!f.optional || hasStat(rawB));
    if (f.optional && !applicableA && !applicableB) return;
    const va = rawA === null || rawA === undefined ? 0 : Number(rawA || 0);
    const vb = rawB === null || rawB === undefined ? 0 : Number(rawB || 0);
    const pa = applicableA ? Math.min(100, (va / f.max) * 100) : 0;
    const pb = applicableB ? Math.min(100, (vb / f.max) * 100) : 0;
    const comparableA = f.lowerBetter && va <= 0 ? Infinity : va;
    const comparableB = f.lowerBetter && vb <= 0 ? Infinity : vb;
    const wa = applicableA && applicableB && (f.lowerBetter ? comparableA < comparableB : va > vb) ? 'color:var(--green)' : '';
    const wb = applicableA && applicableB && (f.lowerBetter ? comparableB < comparableA : vb > va) ? 'color:var(--green)' : '';
    html += `
      <div class="compare-bar-row">
        <div class="compare-bar-val left" style="${wa}">${applicableA ? fmtStat(rawA) : 'N/D'}</div>
        <div class="compare-bar left"><div class="fill" style="width:${pa}%"></div></div>
        <div class="compare-bar-label">${f.label}</div>
        <div class="compare-bar right"><div class="fill" style="width:${pb}%"></div></div>
        <div class="compare-bar-val right" style="${wb}">${applicableB ? fmtStat(rawB) : 'N/D'}</div>
      </div>
    `;
  });
  html += '</div>';
  const target = document.getElementById('cmp-bars');
  if (target) target.innerHTML = html;
}

function renderConfrontos() {
  const query = normalizeSearchText(CONFRONTOS_SEARCH);
  const matches = playerStatMatches().filter(m => {
    if (!query) return true;
    return normalizeSearchText(m.opponent).includes(query);
  });
  let html = `
    <div class="section-title">Confrontos &middot; ${currentScopeLabel()}</div>
    <div class="confront-filter">
      <input class="confront-search" type="search" placeholder="Filtrar advers&aacute;rio..."
        value="${escapeAttr(CONFRONTOS_SEARCH)}" oninput="setConfrontosSearch(this.value)">
    </div>
  `;
  if (!matches.length) {
    return html + '<div class="empty-state">Nenhuma partida salva para este filtro</div>';
  }
  html += '<div class="confronts-grid">';
  matches.forEach(m => {
    const top = (m.players_ratings || [])[0];
    const displayDate = matchDisplayDate(m);
    const ignoredBadge = isIgnoredMatch(m) ? ' &middot; <span class="tag d">DESCONSID.</span>' : '';
    html += `
      <div class="confront-card" onclick="showMatchDetails('${m.match_id}')" style="cursor:pointer;">
        <div>
          <div class="confront-name">${displayDate} &middot; VS ${String(m.opponent || '').toUpperCase()}</div>
          <div style="font-size:11px;color:var(--text-2);margin-top:4px;">${m.match_type}${ignoredBadge} &middot; MOM ${m.mom || '-'} ${m.mom_rating ? '(' + m.mom_rating + ')' : ''}${top ? ' &middot; Melhor Sofi: ' + top.name + ' ' + top.sofi_rating : ''}</div>
        </div>
        <div class="confront-vs">
          <span class="vs-tag ${m.result.toLowerCase()}">${m.result}</span>
          <span style="margin-left:8px;color:var(--text);font-weight:700;">${m.score}</span>
        </div>
      </div>
    `;
  });
  html += '</div>';
  return html;
}

function normalizeSearchText(value) {
  try {
    return String(value || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().trim();
  } catch (e) {
    return String(value || '').toLowerCase().trim();
  }
}

function setConfrontosSearch(value) {
  CONFRONTOS_SEARCH = value || '';
  if (CURRENT_TAB === 'confrontos') renderTab();
}

function normalizePlayerFamily(pos) {
  pos = String(pos || '').toLowerCase();
  if (['goalkeeper','gk','gol','goleiro'].includes(pos)) return 'GK';
  if (['defender','def','cb','zagueiro','zag','lb','rb','lwb','rwb','lateral'].includes(pos)) return 'DEF';
  if (['midfielder','mid','meia','cm','cdm','cam','lm','rm','volante'].includes(pos)) return 'MID';
  if (['forward','fwd','atacante','st','cf','lw','rw','lf','rf','ponta'].includes(pos)) return 'FWD';
  return 'MID';
}

function familyToPositionLabel(family) {
  return {GK:'GK', DEF:'defender', MID:'midfielder', FWD:'forward'}[family] || 'midfielder';
}

function profileForPlayer(name) {
  return PLAYER_PROFILES[name] || PLAYER_PROFILES[String(name || '').trim()] || {};
}

function isPlayerIgnored(name) {
  const profile = profileForPlayer(name);
  return !!(profile && (profile.ignored || profile.is_ignored || profile.profile_ignored));
}

function hasCompletePlayerProfile(name) {
  if (isPlayerIgnored(name)) return false;
  const profile = profileForPlayer(name);
  return !!(
    String(profile.manual_position || '').trim() &&
    String(profile.archetype || '').trim() &&
    Array.isArray(profile.playstyles) &&
    profile.playstyles.filter(Boolean).length
  );
}

function effectiveMinGamesForScope() {
  return MIN_RANKING_GAMES;
}

function eligibleRankingPlayers(players) {
  const minGames = effectiveMinGamesForScope();
  return (players || []).filter(p => !isPlayerIgnored(p.name) && Number(clubGamesForPlayer(p.name) || 0) >= minGames);
}

function eligibleIdealPlayers() {
  const minGames = MIN_IDEAL_GAMES;
  return scopedPlayers().filter(p => !isPlayerIgnored(p.name) && Number(clubGamesForPlayer(p.name) || 0) >= minGames && hasCompletePlayerProfile(p.name));
}

function inferPlayerPositionIntel(player) {
  const profile = profileForPlayer(player.name);
  const counts = player.position_counts || {GK:0, DEF:0, MID:0, FWD:0};
  if (profile.manual_position) {
    const fam = normalizePlayerFamily(profile.manual_position);
    const totalApps = Number(player.games || player.history_apps || 0);
    return {family: fam, label: familyToPositionLabel(fam), source: 'cadastro admin', apps: totalApps, counts};
  }

  let apps = Number(player.games || player.history_apps || 0);
  const registered = normalizePlayerFamily(player.favorite_position || player.position);
  const last = normalizePlayerFamily(player.last_match_position || '');
  let family = registered;
  let source = 'posição favorita EA';

  if (apps > 0) {
    const sorted = Object.entries(counts).sort((a,b) => b[1] - a[1]);
    const top = sorted[0];
    const topShare = top ? top[1] / Math.max(apps, 1) : 0;
    const gkShare = (counts.GK || 0) / Math.max(apps, 1);
    const maxOutfield = Math.max(counts.DEF || 0, counts.MID || 0, counts.FWD || 0);
    if (registered === 'GK' || ((counts.GK || 0) >= 2 && gkShare >= 0.5 && (counts.GK || 0) >= maxOutfield)) {
      family = 'GK';
      source = registered === 'GK' ? 'posição favorita EA' : 'histórico como GK';
    } else if (top && top[1] >= 2 && topShare >= 0.45 && top[0] !== 'GK') {
      family = top[0];
      source = 'últimos jogos';
    } else if (last && last !== 'GK') {
      family = last;
      source = 'último jogo';
    }
  }
  return {family, label: familyToPositionLabel(family), source, apps, counts};
}
const FORMATION_SLOTS = {
  '3-5-2': ['GK','LCB','CB','RCB','LM','LCM','CM','RCM','RM','LST','RST'],
  '3-4-3': ['GK','LCB','CB','RCB','LM','LCM','RCM','RM','LW','ST','RW'],
  '3-4-1-2': ['GK','LCB','CB','RCB','LM','LCM','RCM','RM','CAM','LST','RST'],
  '3-1-4-2': ['GK','LCB','CB','RCB','CDM','LM','LCM','RCM','RM','LST','RST'],
  '3-4-2-1': ['GK','LCB','CB','RCB','LM','LCM','RCM','RM','LF','RF','ST'],
  '4-3-3': ['GK','LB','LCB','RCB','RB','LCM','CM','RCM','LW','ST','RW'],
  '4-3-3 Defensivo': ['GK','LB','LCB','RCB','RB','CDM','LCM','RCM','LW','ST','RW'],
  '4-3-3 Ofensivo': ['GK','LB','LCB','RCB','RB','LCM','RCM','CAM','LW','ST','RW'],
  '4-3-2-1': ['GK','LB','LCB','RCB','RB','LCM','CM','RCM','LF','RF','ST'],
  '4-4-2': ['GK','LB','LCB','RCB','RB','LM','LCM','RCM','RM','LST','RST'],
  '4-1-4-1': ['GK','LB','LCB','RCB','RB','CDM','LM','LCM','RCM','RM','ST'],
  '4-5-1': ['GK','LB','LCB','RCB','RB','LM','LCM','CM','RCM','RM','ST'],
  '4-2-3-1': ['GK','LB','LCB','RCB','RB','LDM','RDM','LAM','CAM','RAM','ST'],
  '4-2-2-2': ['GK','LB','LCB','RCB','RB','LDM','RDM','LAM','RAM','LST','RST'],
  '4-1-2-1-2': ['GK','LB','LCB','RCB','RB','CDM','LCM','RCM','CAM','LST','RST'],
  '4-2-4': ['GK','LB','LCB','RCB','RB','LDM','RDM','LW','LST','RST','RW'],
  '5-3-2': ['GK','LWB','LCB','CB','RCB','RWB','LCM','CM','RCM','LST','RST'],
  '5-2-3': ['GK','LWB','LCB','CB','RCB','RWB','LCM','RCM','LW','ST','RW'],
  '5-2-1-2': ['GK','LWB','LCB','CB','RCB','RWB','LDM','RDM','CAM','LST','RST'],
  '5-4-1': ['GK','LWB','LCB','CB','RCB','RWB','LM','LCM','RCM','RM','ST'],
};
const ROLE_COORDS = {
  GK:[50,94], LB:[16,78], LWB:[12,66], LCB:[32,82], CB:[50,84], RCB:[68,82], RB:[84,78], RWB:[88,66],
  CDM:[50,66], LDM:[38,66], RDM:[62,66], LCM:[34,54], CM:[50,51], RCM:[66,54], LM:[14,48], RM:[86,48],
  LAM:[32,35], CAM:[50,33], RAM:[68,35], LW:[20,22], RW:[80,22], LF:[38,24], RF:[62,24], ST:[50,15], LST:[39,15], RST:[61,15],
};

const ROLE_DESC = {
  GK:'Goleiro - protege a meta e inicia a saída de bola.',
  LB:'Lateral esquerdo - amplitude, cobertura e apoio pela esquerda.', RB:'Lateral direito - amplitude, cobertura e apoio pela direita.',
  LWB:'Ala esquerdo - corredor inteiro, apoio ofensivo e recomposição.', RWB:'Ala direito - corredor inteiro, apoio ofensivo e recomposição.',
  LCB:'Zagueiro pela esquerda - cobertura e primeira construção.', CB:'Zagueiro central - lidera a linha defensiva.', RCB:'Zagueiro pela direita - cobertura e duelos laterais.',
  CDM:'Volante - protege a defesa e organiza a saída.', LDM:'Volante esquerdo - equilíbrio, cobertura e passe curto.', RDM:'Volante direito - equilíbrio, cobertura e pressão.',
  LCM:'Meia central esquerdo - conexão, apoio e chegada.', CM:'Meia central - dita ritmo e liga defesa/ataque.', RCM:'Meia central direito - conexão, apoio e chegada.',
  LM:'Meia/ala esquerdo - amplitude e criação pelo lado.', RM:'Meia/ala direito - amplitude e criação pelo lado.',
  CAM:'Meia ofensivo - cria chances entre linhas.', LAM:'Meia ofensivo esquerdo - corta para dentro e cria.', RAM:'Meia ofensivo direito - corta para dentro e cria.',
  LW:'Ponta esquerda - profundidade e finalização pelo lado.', RW:'Ponta direita - profundidade e finalização pelo lado.',
  LF:'Atacante/ponta interior esquerdo - ataca meia-lua e profundidade.', RF:'Atacante/ponta interior direito - ataca meia-lua e profundidade.',
  ST:'Centroavante - referência, gols e ataque à área.', LST:'Atacante esquerdo - ataca espaços e combina por dentro.', RST:'Atacante direito - ataca espaços e combina por dentro.',
};

const ROLE_PREF = {
  GK:['GK'], LB:['DEF','MID'], RB:['DEF','MID'], LWB:['DEF','MID'], RWB:['DEF','MID'], LCB:['DEF'], CB:['DEF'], RCB:['DEF'],
  CDM:['MID','DEF'], LDM:['MID','DEF'], RDM:['MID','DEF'], LCM:['MID'], CM:['MID'], RCM:['MID'], LM:['MID','FWD'], RM:['MID','FWD'],
  CAM:['MID','FWD'], LAM:['MID','FWD'], RAM:['MID','FWD'], LW:['FWD','MID'], RW:['FWD','MID'], LF:['FWD','MID'], RF:['FWD','MID'], ST:['FWD'], LST:['FWD'], RST:['FWD'],
};

function roleScore(p, targetFamily) {
  const rating = Number(p.rating || 0) * 10;
  if (targetFamily === 'DEF') return rating + Number(p.tackle_pct || 0) * 0.08 + Number(p.mom || 0) * 0.05;
  if (targetFamily === 'MID') return rating + Number(p.assists_per_game || 0) * 4 + Number(p.pass_pct || 0) * 0.05;
  if (targetFamily === 'FWD') return rating + Number(p.goals_per_game || 0) * 5 + Number(p.assists_per_game || 0) * 2;
  return rating;
}


function lineupStorageKey() {
  const clubId = (DATA && DATA.club && DATA.club.id) || (AUTH_USER && AUTH_USER.club_id) || 'default';
  return 'scout_manual_lineups_' + clubId;
}
function loadManualLineups() {
  try { MANUAL_LINEUPS = JSON.parse(localStorage.getItem(lineupStorageKey()) || '{}') || {}; } catch (e) { MANUAL_LINEUPS = {}; }
  return MANUAL_LINEUPS;
}
function saveManualLineups() { try { localStorage.setItem(lineupStorageKey(), JSON.stringify(MANUAL_LINEUPS || {})); } catch (e) {} }
function setIdealMode(mode) {
  IDEAL_MODE = mode === 'manual' ? 'manual' : 'auto';
  localStorage.setItem('scout_ideal_mode', IDEAL_MODE);
  renderTab();
}
function setManualLineupPlayer(slot, name) {
  loadManualLineups();
  if (!MANUAL_LINEUPS[IDEAL_FORMATION]) MANUAL_LINEUPS[IDEAL_FORMATION] = {};
  if (name) MANUAL_LINEUPS[IDEAL_FORMATION][slot] = name;
  else delete MANUAL_LINEUPS[IDEAL_FORMATION][slot];
  saveManualLineups();
  renderTab();
}
function selectedManualName(slot) {
  loadManualLineups();
  return ((MANUAL_LINEUPS[IDEAL_FORMATION] || {})[slot] || '');
}
function applyManualLineup(team) {
  if (IDEAL_MODE !== 'manual') return team;
  loadManualLineups();
  const slots = FORMATION_SLOTS[IDEAL_FORMATION] || FORMATION_SLOTS['3-5-2'];
  const byName = {};
  eligibleIdealPlayers().forEach(p => {
    const intel = inferPlayerPositionIntel(p);
    byName[p.name] = {...p, family:intel.family, position:intel.label, position_source:intel.source, position_counts:intel.counts, history_apps:intel.apps};
  });
  const used = new Set();
  const picked = [];
  const manual = MANUAL_LINEUPS[IDEAL_FORMATION] || {};
  slots.forEach(slot => {
    const name = manual[slot];
    const p = name ? byName[name] : null;
    if (!p || used.has(p.name)) return;
    used.add(p.name);
    const [x,y] = ROLE_COORDS[slot] || [50,50];
    const wanted = ROLE_PREF[slot] || ['MID'];
    const fit = p.family === wanted[0] ? 'natural' : wanted.includes(p.family) ? 'adaptado' : 'manual';
    picked.push({...p, role:slot, field_pos:slot, x, y, fit, role_description: ROLE_DESC[slot], selection_score: Math.round(roleScore(p, wanted[0]) * 10) / 10});
  });
  return {formation: IDEAL_FORMATION, formation_name:`Formação ${IDEAL_FORMATION}`, slots, players:picked, missing_slots:slots.filter(s => !picked.some(p => p.role === s)), manual:true};
}
function profilePlaystyleBadges(name, limit=3) {
  const profile = profileForPlayer(name);
  const list = (profile.playstyles || []).slice(0, limit);
  if (!list.length) return '<span style="color:var(--text-3);font-size:10px;">Sem PlayStyles cadastradas</span>';
  return list.map(x => `<span class="tag liga" style="margin:2px 4px 2px 0;">${playstyleIcon(x)} ${playstyleLabel(x)}</span>`).join('');
}
async function exportIdealJpeg() {
  const target = document.getElementById('idealExportArea');
  if (!target) return;
  try {
    if (typeof html2canvas === 'undefined') throw new Error('Biblioteca de exportação ainda não carregou');
    const canvas = await html2canvas(target, {backgroundColor:'#050805', scale:2, useCORS:true});
    const a = document.createElement('a');
    a.href = canvas.toDataURL('image/jpeg', 0.92);
    a.download = `time-ideal-${IDEAL_FORMATION}.jpg`;
    a.click();
  } catch (e) { alert('Erro ao exportar JPEG: ' + e.message); }
}


function buildIdealTeamClient(formation) {
  const slots = FORMATION_SLOTS[formation] || FORMATION_SLOTS['3-5-2'];
  const pool = eligibleIdealPlayers().map(p => { const intel = inferPlayerPositionIntel(p); return {...p, family: intel.family, position: intel.label, position_source: intel.source, position_counts: intel.counts, history_apps: intel.apps}; }).sort((a,b) => Number(b.rating || 0) - Number(a.rating || 0));
  const used = new Set();
  const picked = [];
  slots.forEach(slot => {
    const wanted = ROLE_PREF[slot] || ['MID'];
    let best = null;
    let bestScore = -999;
    pool.forEach(p => {
      if (used.has(p.name)) return;
      if (slot === 'GK' && p.family !== 'GK') return;
      let fitBonus = 0;
      if (p.family === wanted[0]) fitBonus = 18;
      else if (wanted.includes(p.family)) fitBonus = 9;
      else fitBonus = -18;
      // GK continua protegido. Nas outras posições, se faltar natural/adaptado,
      // completa o XI com o melhor jogador restante em vez de deixar buraco no campo.
      const score = roleScore(p, wanted[0]) + fitBonus;
      if (score > bestScore) { bestScore = score; best = p; }
    });
    if (best) {
      used.add(best.name);
      const [x,y] = ROLE_COORDS[slot] || [50,50];
      const fit = best.family === wanted[0] ? 'natural' : wanted.includes(best.family) ? 'adaptado' : 'improvisado';
      picked.push({...best, role:slot, field_pos:slot, x, y, fit, role_description: ROLE_DESC[slot], selection_score: Math.round(bestScore * 10) / 10});
    }
  });
  const autoTeam = {formation, formation_name:`Formação ${formation}`, slots, players:picked, missing_slots:slots.filter(s => !picked.some(p => p.role === s))};
  return IDEAL_MODE === 'manual' ? applyManualLineup(autoTeam) : autoTeam;
}

function setIdealFormation(value) {
  IDEAL_FORMATION = value;
  if (!isAdmin()) {
    document.querySelectorAll('.tab').forEach(el => {
      if (['JOGADORES','COMPARAR','CADASTRO','ALERTAS','CONFIG','USUÁRIOS','USUARIOS'].includes((el.textContent || '').trim())) el.remove();
    });
  }
  renderTab();
}

function playstyleIcon(nameOrCode) {
  const key = String(nameOrCode || '').toLowerCase();
  const map = {
    'finesse shot':'🎯', 'chute colocado':'🎯',
    'chip shot':'🧤', 'cavadinha':'🧤',
    'power shot':'💥', 'chute forte':'💥',
    'dead ball':'🎯', 'bola parada':'🎯',
    'precision header':'🦅', 'cabeceio forte':'🦅', 'power header':'🦅',
    'acrobatic':'🤸', 'acrobático':'🤸',
    'low driven shot':'⬇', 'chute rasteiro':'⬇',
    'gamechanger':'⚡', 'decisivo':'⚡',
    'incisive pass':'🧭', 'passe incisivo':'🧭',
    'pinged pass':'➡', 'passe pingado':'➡',
    'long ball pass':'↗', 'lançamento longo':'↗', 'bola longa':'↗',
    'tiki taka':'🔁', 'tiki-taka':'🔁',
    'whipped pass':'〰', 'cruzamento tenso':'〰',
    'inventive':'🎩', 'inventivo':'🎩', 'trivela':'🎩', 'flair':'🎩',
    'jockey':'🕺', 'contenção':'🕺',
    'block':'🚧', 'bloqueio':'🚧',
    'intercept':'🪝', 'interceptação':'🪝',
    'anticipate':'🦊', 'antecipação':'🦊',
    'slide tackle':'🛝', 'carrinho':'🛝',
    'aerial fortress':'🛡', 'fortaleza aérea':'🛡', 'jogo aéreo':'🛡', 'aerial':'🛡',
    'technical':'🎮', 'técnico':'🎮',
    'rapid':'💨', 'rápido com bola':'💨',
    'first touch':'🧲', 'primeiro toque':'🧲',
    'trickster':'✨', 'driblador':'✨',
    'press proven':'🧱', 'resistente à pressão':'🧱',
    'quick step':'🚀', 'arranque':'🚀',
    'relentless':'♾', 'incansável':'♾',
    'long throw':'🙌', 'arremesso longo':'🙌',
    'bruiser':'💪', 'brigador':'💪',
        'far throw':'🎯', 'reposição longa':'🎯',
    'footwork':'🦶', 'defesa com os pés':'🦶',
    'cross claimer':'🧤', 'pegador de cruzamento':'🧤',
    'rush out':'🏃', 'saída rápida':'🏃',
    'far reach':'🪽', 'alcance longo':'🪽',
    'deflector':'🪞', 'defletor':'🪞'
  };
  return map[key] || '◆';
}

function archetypeIcon(name) {
  const key = String(name || '').toLowerCase();
  const map = {
    'finisher':'🎯', 'finalizador':'🎯', 'target':'🗼', 'referência':'🗼', 'referencia':'🗼', 'magician':'🎩', 'mago':'🎩',
    'creator':'🧠', 'criador':'🧠', 'maestro':'🎼', 'recycler':'♻️', 'reciclador':'♻️', 'spark':'⚡', 'faísca':'⚡', 'faisca':'⚡',
    'boss':'🛡', 'chefia':'🛡', 'marauder':'↕', 'saqueador':'↕', 'progressor':'↗', 'engine':'⚙', 'motor':'⚙',
    'shot stopper':'🧱', 'goleiro muralha':'🧱', 'sweeper keeper':'🧤', 'goleiro líbero':'🧤', 'goleiro libero':'🧤',
    'chefia':'🛡', 'líbero':'↗', 'libero':'↗', 'motor':'⚙', 'paredão':'🧱', 'goleiro líbero':'🧤'
  };
  return map[key] || '◆';
}
function styleIconHtml(icon, plus=false) {
  return `<span class="style-icon ${plus ? 'plus' : ''}" aria-hidden="true"><span>${icon}</span></span>`;
}
function normalizePlaystyleName(value) {
  const v = String(value || '').trim();
  const found = PLAYSTYLE_CATALOG.find(ps => ps.code === v || ps.name === v);
  if (found) return found.code;
  const map = {
    'Chute colocado':'Finesse Shot', 'Finesse Shot':'Finesse Shot', 'Finesse':'Finesse Shot',
    'Cavadinha':'Chip Shot', 'Chip Shot':'Chip Shot', 'Superchute':'Power Shot', 'Chute forte':'Power Shot', 'Power Shot':'Power Shot',
    'Bola parada':'Dead Ball', 'Dead Ball':'Dead Ball', 'Cabeceio preciso':'Precision Header', 'Cabeçada precisa':'Precision Header', 'Precision Header':'Precision Header',
    'Acrobático':'Acrobatic', 'Acrobata':'Acrobatic', 'Acrobatic':'Acrobatic', 'Chute rasteiro':'Low Driven Shot', 'Low Driven Shot':'Low Driven Shot',
    'Vanguarda':'Gamechanger', 'Decisivo':'Gamechanger', 'Gamechanger':'Gamechanger', 'Passe incisivo':'Incisive Pass', 'Incisive Pass':'Incisive Pass',
    'Passe forte':'Pinged Pass', 'Passe pingado':'Pinged Pass', 'Pinged Pass':'Pinged Pass', 'Passe longo':'Long Ball Pass', 'Lançamento longo':'Long Ball Pass', 'Long Ball Pass':'Long Ball Pass',
    'Tiki Taka':'Tiki Taka', 'Cruzamento preciso':'Whipped Pass', 'Cruzamento tenso':'Whipped Pass', 'Whipped Pass':'Whipped Pass', 'Criativo':'Inventive', 'Inventivo':'Inventive', 'Inventive':'Inventive',
    'Cercar':'Jockey', 'Jockey':'Jockey', 'Barreira':'Block', 'Bloqueio':'Block', 'Block':'Block', 'Interceptação':'Intercept', 'Interceptacao':'Intercept', 'Intercept':'Intercept',
    'Antecipação':'Anticipate', 'Antecipacao':'Anticipate', 'Antecipar':'Anticipate', 'Anticipate':'Anticipate', 'Carrinho':'Slide Tackle', 'Slide Tackle':'Slide Tackle',
    'Força aérea':'Aerial Fortress', 'Forca aerea':'Aerial Fortress', 'Fortaleza aérea':'Aerial Fortress', 'Jogo aéreo':'Aerial Fortress', 'Aerial Fortress':'Aerial Fortress',
    'Condução ágil':'Technical', 'Conducao agil':'Technical', 'Técnico':'Technical', 'Tecnico':'Technical', 'Technical':'Technical', 'Veloz':'Rapid', 'Rápido':'Rapid', 'Rapido':'Rapid', 'Rapid':'Rapid',
    'Domínio':'First Touch', 'Dominio':'First Touch', 'Primeiro toque':'First Touch', 'First Touch':'First Touch', 'Ilusionista':'Trickster', 'Malabarista':'Trickster', 'Trickster':'Trickster',
    'Cabeça fria':'Press Proven', 'Cabeca fria':'Press Proven', 'Resistente à pressão':'Press Proven', 'Resistente a pressao':'Press Proven', 'Press Proven':'Press Proven',
    'Impulso':'Quick Step', 'Passo rápido':'Quick Step', 'Passo rapido':'Quick Step', 'Quick Step':'Quick Step', 'Incansável':'Relentless', 'Incansavel':'Relentless', 'Relentless':'Relentless',
    'Lateral longo':'Long Throw', 'Arremesso lateral longo':'Long Throw', 'Long Throw':'Long Throw', 'Xerife':'Bruiser', 'Brigador':'Bruiser', 'Bruiser':'Bruiser',
    'Arremesso longo':'Far Throw', 'Far Throw':'Far Throw', 'Defesa com os pés':'Footwork', 'Defesa com os pes':'Footwork', 'Footwork':'Footwork',
    'Saída aérea':'Cross Claimer', 'Saida aerea':'Cross Claimer', 'Pegador de cruzamento':'Cross Claimer', 'Cross Claimer':'Cross Claimer', 'Saída mano a mano':'Rush Out', 'Saida mano a mano':'Rush Out', 'Saída rápida':'Rush Out', 'Saida rapida':'Rush Out', 'Rush Out':'Rush Out',
    'Joga luva':'Far Reach', 'Alcance longo':'Far Reach', 'Far Reach':'Far Reach', 'Espalma':'Deflector', 'Espalmador':'Deflector', 'Deflector':'Deflector'
  };
  return map[v] || v;
}

function normalizeArchetypeName(value) {
  const v = String(value || '').trim();
  const found = ARCHETYPE_CATALOG.find(a => a.code === v || a.name === v);
  if (found) return found.code;
  const map = {
    'Capitã':'Finisher', 'Capita':'Finisher', 'Finalizador':'Finisher', 'Finisher':'Finisher', 'Alvo':'Target', 'Referência':'Target', 'Referencia':'Target', 'Target':'Target',
    'Bruxo':'Magician', 'Mago':'Magician', 'Magician':'Magician', 'Cérebro':'Creator', 'Cerebro':'Creator', 'Criador':'Creator', 'Creator':'Creator', 'Maestro':'Maestro',
    'Compasso':'Recycler', 'Reciclador':'Recycler', 'Recycler':'Recycler', 'Gatilho':'Spark', 'Faísca':'Spark', 'Faisca':'Spark', 'Spark':'Spark',
    'Chefia':'Boss', 'Boss':'Boss', 'Líder':'Boss', 'Lider':'Boss',
    'Comandante':'Marauder', 'Saqueador':'Marauder', 'Marauder':'Marauder', 'Ambivalente':'Progressor', 'Progressor':'Progressor', 'Motorzinho':'Engine', 'Motor':'Engine', 'Engine':'Engine',
    'Muralha':'Shot Stopper', 'Goleiro muralha':'Shot Stopper', 'Shot Stopper':'Shot Stopper', 'GL-Linha':'Sweeper Keeper', 'GL Linha':'Sweeper Keeper', 'Goleiro líbero':'Sweeper Keeper', 'Goleiro libero':'Sweeper Keeper', 'Sweeper Keeper':'Sweeper Keeper'
  };
  return map[v] || v;
}

function playstyleLabel(value) {
  const code = normalizePlaystyleName(value);
  const found = PLAYSTYLE_CATALOG.find(ps => ps.code === code || ps.name === value);
  return found ? found.name : String(value || '');
}

function archetypeLabel(value) {
  const code = normalizeArchetypeName(value);
  const found = ARCHETYPE_CATALOG.find(a => a.code === code || a.name === value);
  return found ? found.name : String(value || '');
}

function playstyleSelectOptions(selected='') {
  selected = normalizePlaystyleName(selected);
  return ['<option value="">Estilo de jogo</option>'].concat(
    PLAYSTYLE_CATALOG.map(ps => `<option value="${ps.code}" ${selected === ps.code ? 'selected' : ''}>${playstyleIcon(ps.code)} ${ps.name}</option>`)
  ).join('');
}

function archetypeSelectOptions(selected='') {
  selected = normalizeArchetypeName(selected);
  return ['<option value="">Arquétipo</option>'].concat(
    ARCHETYPE_CATALOG.map(a => `<option value="${a.code}" ${selected === a.code ? 'selected' : ''}>${archetypeIcon(a.code)} ${a.name} &middot; ${a.group}</option>`)
  ).join('');
}

function manualPositionSelectOptions(selected='') {
  const opts = [
    ['', 'AUTO'], ['GK','GK - Goleiro'], ['CB','CB - Zagueiro Central'], ['LB','LB - Lateral Esq.'], ['RB','RB - Lateral Dir.'],
    ['CDM','CDM - Volante'], ['CM','CM - Meia'], ['CAM','CAM - Meia Ofensivo'], ['LM','LM - Ala/Meia Esq.'], ['RM','RM - Ala/Meia Dir.'],
    ['LW','LW - Ponta Esq.'], ['RW','RW - Ponta Dir.'], ['ST','ST - Atacante']
  ];
  return opts.map(([v,l]) => `<option value="${v}" ${String(selected || '') === v ? 'selected' : ''}>${l}</option>`).join('');
}


async function loadClubUsers() {
  if (!isAdmin()) return [];
  try {
    const r = await authFetch('/api/admin/users');
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao carregar usuários');
    CLUB_USERS = data.users || [];
    CLUB_USER_STATUS = CLUB_USERS;
  } catch (e) {
    console.warn('Erro ao carregar usuarios do clube', e);
    CLUB_USERS = [];
  }
  return CLUB_USERS;
}

async function deleteClubUser(userId, nome) {
  if (!confirm(`Excluir o acesso de ${nome || 'este usuário'}?`)) return;
  try {
    const r = await authFetch('/api/admin/users/' + encodeURIComponent(userId), {method:'DELETE'});
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao excluir usuário');
    await loadClubUsers();
    renderTab();
  } catch (e) {
    alert(e.message);
  }
}

async function toggleClubUserLogin(userId, enable, nome) {
  const label = nome || 'este usu&aacute;rio';
  const msg = enable ? `Ativar o login de ${label}?` : `Desativar o login de ${label}?`;
  if (!confirm(msg)) return;
  try {
    const r = await authFetch('/api/admin/users/' + encodeURIComponent(userId) + '/status', {
      method:'PUT',
      headers:{'Content-Type':'application/json'},
      body: JSON.stringify({is_active: !!enable, status: enable ? 'ativo' : 'bloqueado'})
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao atualizar login');
    await loadClubUsers();
    renderTab();
    alert(enable ? 'Login ativado.' : 'Login desativado.');
  } catch (e) {
    alert(e.message);
  }
}


function renderClubUsersAdmin() {
  const rows = (CLUB_USERS || []).map(u => {
    const self = u.id === AUTH_USER?.id;
    const active = !!u.is_active && (u.status || 'ativo') === 'ativo';
    return `
    <div class="profile-row profile-user-row">
      <div><div class="profile-name">${escapeAttr(u.nome || '-')}</div><div class="profile-meta">Usu&aacute;rio/ID FIFA: ${escapeAttr(u.usuario || '-')}</div></div>
      <div>${escapeAttr(u.clube || '')}</div>
      <div><span class="tag ${u.cargo === 'admin' ? 'liga' : 'amistoso'}">${escapeAttr(u.cargo || 'jogador')}</span></div>
      <div><span class="tag ${active ? 'liga' : (u.status === 'pendente' ? 'e' : 'd')}">${active ? 'ativo' : (u.status || 'inativo')}</span></div>
      <button class="btn-mini ${active ? 'danger' : ''}" onclick="toggleClubUserLogin('${escapeAttr(u.id)}', ${active ? 'false' : 'true'}, '${escapeAttr(u.nome || u.usuario)}')" ${self ? 'disabled' : ''}>${active ? 'Desativar login' : 'Ativar login'}</button>
      <button class="btn-mini danger" onclick="deleteClubUser('${escapeAttr(u.id)}','${escapeAttr(u.nome || u.usuario)}')" ${self ? 'disabled' : ''}>Excluir</button>
    </div>`;
  }).join('');
  return `
    <div class="section-title">Usu&aacute;rios cadastrados no clube</div>
    <div style="color:var(--text-2);font-size:12px;margin-bottom:12px;line-height:1.5;">Aqui o admin vê todos os acessos cadastrados no clube. O ideal é o usuário ser igual ao ID/nome do FIFA/EA FC para o Meu Scout puxar automaticamente as estat&iacute;sticas certas.</div>
    <div class="profile-list">${rows || '<div class="empty-state" style="padding:30px 20px;">Nenhum usuário cadastrado encontrado.</div>'}</div>
  `;
}


async function loadOwnerClubs() {
  if (!isOwnerAdmin()) return [];
  try {
    const r = await authFetch('/api/owner/clubs');
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao carregar clubes');
    OWNER_CLUBS = data.clubs || [];
  } catch (e) {
    console.warn('Erro ao carregar clubes liberados', e);
    OWNER_CLUBS = [];
  }
  return OWNER_CLUBS;
}

async function addOwnerClub(ev) {
  ev.preventDefault();
  const input = document.getElementById('owner-club-name');
  const msg = document.getElementById('owner-club-msg');
  const clube = (input?.value || '').trim();
  if (!clube) return;
  if (msg) msg.textContent = 'Cadastrando clube...';
  try {
    const r = await authFetch('/api/owner/clubs', {
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body: JSON.stringify({clube})
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao cadastrar clube');
    if (input) input.value = '';
    await loadOwnerClubs();
    renderTab();
    alert('Clube liberado para cadastro.');
  } catch (e) {
    if (msg) msg.textContent = e.message;
    alert(e.message);
  }
}

async function deleteOwnerClub(clubId, clube) {
  if (!confirm(`Remover ${clube || 'este clube'} da lista liberada? Novos cadastros serao bloqueados.`)) return;
  try {
    const r = await authFetch('/api/owner/clubs/' + encodeURIComponent(clubId), {method:'DELETE'});
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao excluir clube');
    await loadOwnerClubs();
    renderTab();
    alert('Clube removido da lista liberada.');
  } catch (e) {
    alert(e.message);
  }
}

async function allowExistingOwnerClub(clubId, clube) {
  if (!clubId) return;
  try {
    const r = await authFetch('/api/owner/clubs', {
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body: JSON.stringify({club_id: clubId, clube: clube || ''})
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao liberar clube');
    await loadOwnerClubs();
    renderTab();
    alert('Clube liberado para cadastro.');
  } catch (e) {
    alert(e.message);
  }
}

function renderOwnerClubsAdmin() {
  const rows = (OWNER_CLUBS || []).map(c => {
    const allowed = !!c.allowed;
    const clubId = escapeAttr(c.club_id || '');
    const clubName = escapeAttr(c.clube || '-');
    return `
    <div class="profile-row profile-user-row owner-user-row">
      <div>
        <div class="profile-name">${clubName}</div>
        <div class="profile-meta">ID EA: ${clubId || '-'} &middot; ${escapeAttr(c.platform || 'common-gen5')}</div>
      </div>
      <div><div class="profile-meta">${allowed ? 'Liberado em' : 'Cadastrado em'}</div>${escapeAttr(formatDateTime(c.created_at || c.updated_at || ''))}</div>
      <div><span class="tag ${allowed ? 'v' : 'd'}">${allowed ? 'Liberado' : 'Bloqueado'}</span></div>
      ${allowed
        ? `<button class="btn-mini danger" onclick="deleteOwnerClub('${clubId}','${clubName}')">Remover liberação</button>`
        : `<button class="btn-mini" onclick="allowExistingOwnerClub('${clubId}','${clubName}')">Liberar</button>`}
    </div>`;
  }).join('');
  return `
    <div class="section-title">Painel master &middot; clubes liberados</div>
    <div style="color:var(--text-2);font-size:12px;margin-bottom:12px;line-height:1.5;">Cadastre aqui os clubes que podem receber novos usuários. Clubes que já foram sincronizados aparecem na lista abaixo; basta clicar em Liberar.</div>
    <form class="agenda-form" onsubmit="addOwnerClub(event)" style="grid-template-columns: 1fr auto;">
      <input id="owner-club-name" type="text" placeholder="Nome do clube exatamente como aparece no Pro Clubs" required>
      <button type="submit" class="btn-primary" style="padding:8px 18px;">Cadastrar / liberar clube</button>
      <div id="owner-club-msg" class="profile-meta" style="grid-column:1 / -1;"></div>
    </form>
    <div class="section-title">Lista de clubes cadastrados</div>
    <div class="profile-list">${rows || '<div class="empty-state" style="padding:30px 20px;">Nenhum clube cadastrado ainda.</div>'}</div>
  `;
}
async function loadOwnerUsers() {
  if (!isOwnerAdmin()) return [];
  try {
    const r = await authFetch('/api/owner/users');
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao carregar usuários');
    OWNER_USERS = data.users || [];
  } catch (e) {
    console.warn('Erro ao carregar usuarios globais', e);
    OWNER_USERS = [];
  }
  return OWNER_USERS;
}

async function updateOwnerUser(userId, patch) {
  try {
    const r = await authFetch('/api/owner/users/' + encodeURIComponent(userId) + '/status', {
      method:'PUT',
      headers:{'Content-Type':'application/json'},
      body: JSON.stringify(patch)
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao atualizar usuário');
    await loadOwnerUsers();
    renderTab();
    alert('Usuário atualizado.');
  } catch (e) {
    alert(e.message);
  }
}

async function deleteOwnerUser(userId, nome) {
  if (!confirm(`Excluir definitivamente ${nome || 'este usuário'}?`)) return;
  try {
    const r = await authFetch('/api/owner/users/' + encodeURIComponent(userId), {method:'DELETE'});
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || 'Erro ao excluir usuário');
    await loadOwnerUsers();
    renderTab();
    alert('Usuário excluído.');
  } catch (e) {
    alert(e.message);
  }
}

function renderOwnerUsersAdmin() {
  const rows = (OWNER_USERS || []).map(u => {
    const self = u.id === AUTH_USER?.id;
    const active = !!u.is_active && (u.status || 'ativo') === 'ativo';
    return `
      <div class="profile-row profile-user-row owner-user-row">
        <div>
          <div class="profile-name">${escapeAttr(u.nome || '-')}</div>
          <div class="profile-meta">Usuário/ID FIFA: ${escapeAttr(u.usuario || '-')}</div>
        </div>
        <div><div class="profile-meta">Clube</div>${escapeAttr(u.clube || '')}</div>
        <select class="btn-mini" onchange="updateOwnerUser('${escapeAttr(u.id)}', {cargo:this.value})" ${self ? 'disabled' : ''}>
          <option value="jogador" ${u.cargo === 'jogador' ? 'selected' : ''}>Jogador</option>
          <option value="admin" ${u.cargo === 'admin' ? 'selected' : ''}>Admin</option>
        </select>
        <select class="btn-mini" onchange="updateOwnerUser('${escapeAttr(u.id)}', {status:this.value, is_active:this.value==='ativo'})" ${self ? 'disabled' : ''}>
          <option value="ativo" ${active ? 'selected' : ''}>Ativo</option>
          <option value="pendente" ${u.status === 'pendente' ? 'selected' : ''}>Pendente</option>
          <option value="bloqueado" ${(!active && u.status !== 'pendente') ? 'selected' : ''}>Bloqueado</option>
        </select>
        <button class="btn-mini ${active ? 'danger' : ''}" onclick="updateOwnerUser('${escapeAttr(u.id)}', {is_active:${active ? 'false' : 'true'}, status:'${active ? 'bloqueado' : 'ativo'}'})" ${self ? 'disabled' : ''}>${active ? 'Desativar' : 'Ativar'}</button>
        <button class="btn-mini danger" onclick="deleteOwnerUser('${escapeAttr(u.id)}','${escapeAttr(u.nome || u.usuario)}')" ${self ? 'disabled' : ''}>Excluir</button>
      </div>`;
  }).join('');
  return `
    <div class="section-title">Painel master · todos os usuários</div>
    <div style="color:var(--text-2);font-size:12px;margin-bottom:12px;line-height:1.5;">Tela exclusiva do login master. Aqui você muda jogador/admin, ativa/desativa login e exclui usuários de qualquer clube cadastrado.</div>
    <div class="profile-list">${rows || '<div class="empty-state" style="padding:30px 20px;">Nenhum usuário cadastrado encontrado.</div>'}</div>
  `;
}

function clubRosterForProfileAlerts() {
  const byName = new Map();
  computePlayersForMatches(DATA.matches || []).forEach(p => {
    if (p && p.name) byName.set(String(p.name).toLowerCase(), p);
  });
  (DATA.players || []).forEach(p => {
    if (!p || !p.name) return;
    const key = String(p.name).toLowerCase();
    if (!byName.has(key)) byName.set(key, p);
  });
  return [...byName.values()].filter(p => p && p.name).sort((a,b) => String(a.name).localeCompare(String(b.name)));
}

function profileMissingFields(profile) {
  const missing = [];
  if (!String(profile?.manual_position || '').trim()) missing.push('posicao/build');
  if (!String(profile?.archetype || '').trim()) missing.push('arquetipo');
  if (!Array.isArray(profile?.playstyles) || !profile.playstyles.filter(Boolean).length) missing.push('PlayStyles');
  return missing;
}

function clubUserForPlayer(name) {
  const keys = new Set(normPlayerKeys(name));
  if (!keys.size) return null;
  return (CLUB_USER_STATUS || []).find(u => {
    return normPlayerKeys(u.usuario).some(k => keys.has(k));
  }) || null;
}

async function refreshProfileAlerts() {
  if (isAdmin()) await loadClubUsers();
  else await loadClubUserStatus();
  await loadPlayerProfiles();
  if (DATA) DATA.player_profiles = {...PLAYER_PROFILES};
  renderTab();
}

function renderAlertList(title, rows, tone='') {
  return `
    <div class="ranking-card">
      <div class="ranking-title">${title} <span style="color:var(--text-2);font-size:12px;">${rows.length}</span></div>
      <div class="ranking-list">
        ${rows.map(item => `
          <div class="ranking-row" onclick="setTab('cadastro')">
            <div class="ranking-pos ${tone}">!</div>
            <div class="ranking-main">
              <div class="ranking-name">${escapeAttr(item.name)}</div>
              <div class="ranking-meta">${escapeAttr(item.meta)}</div>
            </div>
            <div class="ranking-value" style="font-size:11px;">${escapeAttr(item.games || 0)}J</div>
          </div>
        `).join('') || '<div class="empty-state" style="padding:24px 10px;">Tudo certo aqui</div>'}
      </div>
    </div>`;
}

function renderAlertasCadastro() {
  const roster = clubRosterForProfileAlerts();
  const semCadastro = [];
  const incompletos = [];
  roster.forEach(p => {
    const user = clubUserForPlayer(p.name);
    const profile = profileForPlayer(p.name);
    const missing = profileMissingFields(profile);
    const games = Number(p.games || p.club_games || p.history_apps || 0);
    if (!user) {
      semCadastro.push({name:p.name, games, meta:'Sem usuario em app_users para este clube'});
    } else if (missing.length) {
      const status = (!!user.is_active && String(user.status || 'ativo').toLowerCase() === 'ativo') ? 'ativo' : (user.status || 'inativo');
      incompletos.push({name:p.name, games, meta:`Login ${status}; falta: ${missing.join(', ')}`});
    }
  });
  semCadastro.sort((a,b) => Number(b.games || 0) - Number(a.games || 0) || String(a.name).localeCompare(String(b.name)));
  incompletos.sort((a,b) => Number(b.games || 0) - Number(a.games || 0) || String(a.name).localeCompare(String(b.name)));
  return `
    <div class="section-title">Alertas de Cadastro</div>
    <div style="color:var(--text-2);font-size:12px;line-height:1.5;margin-bottom:12px;">
      Cadastro aqui significa existir na coluna usuario da app_users. Perfil incompleto significa que o usuario existe, mas ainda falta posi&ccedil;&atilde;o/build, arqu&eacute;tipo ou PlayStyles em player_profiles.
    </div>
    <div style="display:flex;justify-content:flex-end;margin-bottom:12px;">
      <button class="btn-mini" style="padding:10px 14px;" onclick="refreshProfileAlerts()">Atualizar do banco</button>
    </div>
    <div class="rankings-grid">
      ${renderAlertList('Jogadores sem cadastro', semCadastro, 'top3')}
      ${renderAlertList('Cadastros incompletos', incompletos, 'top2')}
    </div>
  `;
}

function helpCard(title, items) {
  return `
    <div class="ranking-card">
      <div class="ranking-title">${title}</div>
      <div style="color:var(--text-2);font-size:13px;line-height:1.65;">
        <ul style="margin:0;padding-left:18px;">${items.map(x => `<li>${x}</li>`).join('')}</ul>
      </div>
    </div>`;
}

function renderAjuda() {
  const common = [
    helpCard('Acesso e permiss&otilde;es', [
      'Admin v&ecirc; todas as telas: sincroniza&ccedil;&atilde;o, jogadores, comparar, confrontos, cadastro, configura&ccedil;&otilde;es, alertas, usu&aacute;rios, clubes, t&iacute;tulos, estilos, advers&aacute;rios e agenda.',
      'Jogador v&ecirc; Vis&atilde;o, Meu Scout, Rankings, Confrontos, Time Ideal, Estilos, Advers&aacute;rios, Ajuda e Agenda.',
      'Cadastro de jogador, altera&ccedil;&atilde;o de cargo, bloqueio de login, libera&ccedil;&atilde;o de clube e configura&ccedil;&otilde;es do clube ficam protegidos para admin.',
    ]),
    helpCard('Filtros e recortes', [
      'A ordem dos filtros &eacute;: primeiro edi&ccedil;&atilde;o do jogo, depois per&iacute;odo ou &uacute;ltimos jogos, depois tipo de partida, depois status da partida.',
      'Edi&ccedil;&atilde;o: Todas edi&ccedil;&otilde;es, FC 26 ou FC 27. A edi&ccedil;&atilde;o &eacute; definida pela data da partida: a partir de 17/09/2026 &agrave;s 20h (in&iacute;cio do acesso antecipado do FC 27) conta como FC 27; antes disso, FC 26. Os bot&otilde;es s&oacute; aparecem quando o clube tem jogos de mais de uma edi&ccedil;&atilde;o.',
      'Quando o clube muda de nome/ID na virada de edi&ccedil;&atilde;o (ex.: Desagregados FC no FC 26 virou Desagregados ES no FC 27), o hist&oacute;rico do clube antigo &eacute; somado ao atual, sem alterar os dados salvos do clube antigo.',
      'Per&iacute;odo: Todos, &Uacute;lt. 5, &Uacute;lt. 10, Semana, M&ecirc;s ou a lista de &uacute;ltimos 1 a 7 jogos.',
      'Tipo: Todas partidas, Liga, Copa ou Amistoso. Esse filtro separa estat&iacute;sticas de liga, copa e amistosos em todas as telas principais.',
      'Status: V&aacute;lidas, Quitadas ou Todas. V&aacute;lidas tira jogos quitados; Quitadas mostra s&oacute; jogos detectados como quitados; Todas mostra v&aacute;lidas + quitadas.',
      'Quitada &eacute; usada principalmente para amistoso abandonado/encerrado fora do fluxo normal, para n&atilde;o contaminar leitura de desempenho.',
      'Amistoso que a pr&oacute;pria EA marca como decidido por abandono (DNF) entra automaticamente como quitada.',
      'Desconsiderada &eacute; uma marca&ccedil;&atilde;o manual do admin em Confrontos. Ela serve para jogo at&iacute;pico, rival desfalcado, teste ou partida que n&atilde;o deve entrar nas an&aacute;lises.',
      'Partidas desconsideradas n&atilde;o devem contar em Vis&atilde;o, Meu Scout, Jogadores, Rankings, Comparar, Confrontos resumidos e Time Ideal.',
      'Os n&uacute;meros exibidos respeitam os filtros selecionados. A regra de elegibilidade, como m&iacute;nimo de jogos para ranking ou escala&ccedil;&atilde;o, usa o total salvo do jogador no clube.',
    ]),
    helpCard('Rankings e compara&ccedil;&atilde;o', [
      'Rankings usam somente jogadores ativos no clube.',
      'Jogador com login bloqueado, pendente ou inativo sai dos rankings at&eacute; ser ativado novamente.',
      'Nota m&eacute;dia, passes e divididas exigem m&iacute;nimo de jogos no clube para evitar jogador com uma partida dominar ranking.',
      'Gols, assist&ecirc;ncias, passes, desarmes e MOM respeitam o filtro selecionado.',
      'Gols e assist&ecirc;ncias aparecem em duas leituras: total para mostrar produ&ccedil;&atilde;o acumulada e por jogo para equilibrar jogadores com quantidades diferentes de partidas. Os demais rankings priorizam valores normalizados e percentuais.',
      'Na tela Comparar d&aacute; para filtrar por posi&ccedil;&atilde;o (Goleiro, Defesa, Meio, Ataque). Com uma posi&ccedil;&atilde;o escolhida, s&oacute; contam os jogos em que o jogador atuou nela. Ex.: goleiro que jogou algumas partidas na linha pode ser comparado s&oacute; pelos jogos como GK.',
      'O card da compara&ccedil;&atilde;o mostra o perfil do pro quando a EA envia: overall (OVR), altura e minutos por jogo.',
      'M&eacute;tricas da EA que nenhum dos dois jogadores tem (por exemplo, partidas antigas sem minutos) n&atilde;o aparecem na compara&ccedil;&atilde;o, para n&atilde;o mostrar zero falso.',
      'O ranking configur&aacute;vel por posi&ccedil;&atilde;o tamb&eacute;m tem Gols/90, G+A/90, Chutes/90, Desarmes/90, Defesas/90, Sem sofrer% (GK), Minutos/J, Score EA/J e Overall do pro.',
      'Na tela Comparar, o bot&atilde;o Analisar compara&ccedil;&atilde;o com IA envia os dois jogadores e o filtro atual (incluindo edi&ccedil;&atilde;o e posi&ccedil;&atilde;o) para gerar um parecer scout textual. A IA considera posi&ccedil;&atilde;o, amostra, efici&ecirc;ncia, regularidade e impacto nos resultados, escolhe um vencedor e justifica o veredito com os n&uacute;meros.',
    ]),
    helpCard('Gloss&aacute;rio das m&eacute;tricas', [
      '<strong>Jogos (J):</strong> partidas do filtro em que o jogador aparece na s&uacute;mula.',
      '<strong>Nota EA:</strong> avalia&ccedil;&atilde;o de 0 a 10 fornecida pelo EA FC ao fim da partida. Nota m&eacute;dia &eacute; a soma das notas dividida pelos jogos.',
      '<strong>Nota Sofi:</strong> nota anal&iacute;tica do sistema, que ajusta a nota EA considerando impacto ofensivo, defensivo, resultado, MOM, clean sheet e posi&ccedil;&atilde;o.',
      '<strong>Gols e G/J:</strong> total de gols e gols divididos pelo n&uacute;mero de jogos.',
      '<strong>Assist&ecirc;ncias e A/J:</strong> total de assist&ecirc;ncias e assist&ecirc;ncias divididas pelo n&uacute;mero de jogos.',
      '<strong>G+A e Part./J:</strong> gols mais assist&ecirc;ncias; participa&ccedil;&otilde;es por jogo &eacute; (gols + assist&ecirc;ncias) dividido pelos jogos.',
      '<strong>Chutes e Chu/J:</strong> finaliza&ccedil;&otilde;es registradas pela EA no total e por partida.',
      '<strong>Finaliz./Gol:</strong> quantidade m&eacute;dia de chutes necess&aacute;rios para marcar. Neste indicador, menor &eacute; melhor. Sem gol, aparece N/D.',
      '<strong>Convers&atilde;o:</strong> gols divididos pelos chutes, multiplicado por 100. Mede a efici&ecirc;ncia das finaliza&ccedil;&otilde;es.',
      '<strong>Passes e Passes/J:</strong> passes completados no total e passes completados por partida.',
      '<strong>Pass%:</strong> passes completados divididos pelas tentativas de passe. N&atilde;o &eacute; volume; &eacute; aproveitamento.',
      '<strong>Desarmes e Des/J:</strong> desarmes conclu&iacute;dos no total e desarmes conclu&iacute;dos por partida.',
      '<strong>Des%:</strong> desarmes conclu&iacute;dos divididos pelas tentativas de desarme. Deve ser lido junto com o volume de desarmes.',
      '<strong>Defesas e Def/J:</strong> defesas registradas nas atua&ccedil;&otilde;es como goleiro; Def/J usa somente os jogos no gol. Para quem nunca atuou como GK, aparece N/D.',
      '<strong>Sem sofrer% (GK / DEF):</strong> percentual de jogos sem sofrer gol, usando os campos separados de clean sheet do goleiro e da defesa que a EA envia em cada partida. S&oacute; conta jogos em que a EA mandou o campo.',
      '<strong>Gols sofridos/J (GK):</strong> gols sofridos com o jogador no gol divididos pelos jogos dele como goleiro. Menor &eacute; melhor. Em partidas antigas, sem o campo da EA, usa os gols que o time sofreu no jogo (o mesmo vale para Sem sofrer%).',
      '<strong>An&aacute;lise com IA por posi&ccedil;&atilde;o:</strong> a an&aacute;lise descobre a posi&ccedil;&atilde;o principal de cada jogador no recorte e usa s&oacute; os jogos nela. Se os dois jogam na mesma posi&ccedil;&atilde;o, o veredito usa os crit&eacute;rios dela, com pesos.',
      '<strong>Goleiro:</strong> gols sofridos/J, jogos sem sofrer gol, % de defesas (defesas / (defesas + gols sofridos)), nota, defesas/J, jogos levando 3+ gols, pontos e regularidade.',
      '<strong>Defensor:</strong> nota, desarmes/J, acerto de desarme, jogos sem sofrer gol, gols sofridos pelo time/J, acerto de passe, vermelhos (menos &eacute; melhor), pontos e G+A/J com peso baixo.',
      '<strong>Meio-campista:</strong> nota, G+A/J, assist&ecirc;ncias/J, acerto e volume de passe, desarmes/J, pontos, regularidade e MOM/J.',
      '<strong>Atacante:</strong> gols/J, G+A/J, convers&atilde;o de chutes, nota, assist&ecirc;ncias/J, chutes/J, MOM/J, pontos e regularidade.',
      '<strong>Posi&ccedil;&otilde;es diferentes:</strong> a an&aacute;lise avisa e compara s&oacute; o que &eacute; comum. Para leitura justa, use o filtro de posi&ccedil;&atilde;o do Comparar.',
      '<strong>Minutos e Min/J:</strong> tempo em campo registrado pela EA (realtimegame), em minutos.',
      '<strong>Estat&iacute;sticas /90:</strong> o n&uacute;mero dividido pelos minutos jogados e multiplicado por 90. Deixa justo comparar quem jogou partidas inteiras com quem entrou, caiu ou saiu antes. Defesas/90 usa s&oacute; os minutos no gol.',
      '<strong>Parado/AFK%:</strong> tempo em que o jogador ficou parado (realtimeidle) dividido pelo tempo em campo. Menor &eacute; melhor.',
      '<strong>Saiu antes%:</strong> percentual de jogos em que o jogador ficou em campo menos de 75% do tempo de quem jogou mais naquela partida (caiu, quitou ou entrou depois). Menor &eacute; melhor.',
      '<strong>Score EA/J:</strong> pontua&ccedil;&atilde;o interna que a EA calcula para o jogador na partida, em m&eacute;dia por jogo.',
      '<strong>Overall (OVR), altura:</strong> perfil atual do pro na EA (members/stats). Vit&oacute;rias% carreira tamb&eacute;m vem pronto da EA.',
      '<strong>N&oacute;s x advers&aacute;rios:</strong> na Vis&atilde;o, m&eacute;dia de chutes, passes, pass%, desarmes, des% e defesas do nosso time contra o rival, usando o total do time que a EA envia em cada jogo.',
      '<strong>Clube na EA:</strong> na Vis&atilde;o, dados oficiais do clube: skill rating, divis&atilde;o atual e melhor, pontos, promo&ccedil;&otilde;es, rebaixamentos, t&iacute;tulos e sequ&ecirc;ncias.',
      '<strong>Dados novos s&oacute; nas partidas novas:</strong> minutos, AFK, gols sofridos, Score EA e time x advers&aacute;rio passaram a ser salvos em dez/2026. Partidas mais antigas ficam fora dessas m&eacute;tricas (N/D), sem virar zero.',
      '<strong>MOM e MOM/J:</strong> vezes eleito melhor da partida e quantidade por jogo.',
      '<strong>Vit&oacute;rias%:</strong> partidas vencidas pelo clube com o jogador em campo divididas pelas partidas dele.',
      '<strong>Invencibilidade:</strong> vit&oacute;rias mais empates com o jogador em campo, divididos pelas partidas dele.',
      '<strong>Pontos/J:</strong> aplica 3 pontos por vit&oacute;ria e 1 por empate, dividindo o total pelos jogos do jogador. Varia de 0 a 3.',
      '<strong>Regularidade (Nota 7+):</strong> percentual de partidas em que o jogador recebeu nota EA igual ou superior a 7.',
      '<strong>Frequ&ecirc;ncia:</strong> partidas disputadas pelo jogador no m&ecirc;s divididas pelo total de partidas salvas do clube no mesmo m&ecirc;s. No Comparar, a Frequ&ecirc;ncia% usa as partidas do clube no filtro atual (edi&ccedil;&atilde;o, per&iacute;odo, tipo e status); com filtro de posi&ccedil;&atilde;o, conta s&oacute; os jogos dele naquela posi&ccedil;&atilde;o.',
      '<strong>N/D:</strong> dado n&atilde;o disponibilizado pela EA ou imposs&iacute;vel de calcular com seguran&ccedil;a; n&atilde;o significa zero.',
    ]),
    helpCard('Confrontos', [
      'Confrontos tamb&eacute;m fica dispon&iacute;vel para jogadores.',
      'Use o campo Filtrar advers&aacute;rio para digitar parte do nome do clube rival e achar jogos rapidamente.',
      'A s&uacute;mula compacta mostra confronto, placar, data, hor&aacute;rio quando existir, ID da partida, MOM, gols, assist&ecirc;ncias, defesas e nota EA dos jogadores.',
      'Abaixo da s&uacute;mula aparecem, quando a EA envia: tabela time x advers&aacute;rio (chutes, passes, desarmes, defesas, vermelhos) e, por jogador, minutos, tempo parado, gols sofridos do goleiro, Score EA e quem saiu antes. Partida decidida por abandono recebe aviso de DNF.',
      'Admin pode marcar uma partida como desconsiderada quando o jogo n&atilde;o deve entrar nas an&aacute;lises.',
    ]),
    helpCard('Meu Scout', [
      'Busca automaticamente o jogador pelo usu&aacute;rio/ID FIFA cadastrado na conta.',
      'Mostra estat&iacute;sticas do jogador somente no clube atual e respeitando os filtros selecionados.',
      'O jogador pode manter seu arqu&eacute;tipo e PlayStyles preenchidos quando essa edi&ccedil;&atilde;o estiver liberada.',
    ]),
    helpCard('Estilos e arqu&eacute;tipos', [
      'A aba Estilos serve como guia de builds: arqu&eacute;tipo, PlayStyles principais, PlayStyles complementares e atributos recomendados.',
      'Os nomes das PlayStyles foram traduzidos para facilitar o uso, mas a ideia segue o modelo do EA FC Clubs.',
      'No cadastro do elenco, arqu&eacute;tipo e PlayStyles salvos ajudam o Time Ideal e a leitura t&aacute;tica.',
    ]),
    helpCard('Advers&aacute;rios', [
      'Permite pesquisar clubes rivais para comparar estat&iacute;sticas gerais, estilo prov&aacute;vel, jogadores fortes e plano de jogo.',
      'Use antes de amistosos, campeonatos e finais para preparar marca&ccedil;&atilde;o, ritmo e pontos de aten&ccedil;&atilde;o.',
    ]),
    helpCard('Agenda', [
      'Registra pr&oacute;ximos jogos, rival, data, hora, tipo de partida, local e observa&ccedil;&otilde;es.',
      'Ajuda o elenco a acompanhar compromissos sem misturar com partidas j&aacute; jogadas.',
    ]),
  ];
  const adminCards = [
    helpCard('Cadastro do elenco', [
      'Use Cadastro para preencher posi&ccedil;&atilde;o/build, arqu&eacute;tipo e PlayStyles.',
      'A posi&ccedil;&atilde;o manual do admin tem prioridade na escala&ccedil;&atilde;o autom&aacute;tica.',
      'Jogadores que n&atilde;o est&atilde;o mais no clube podem ser ocultados/desativados para limpar rankings e Time Ideal.',
      'Use Alertas para ver quem est&aacute; sem cadastro ou com cadastro incompleto, ordenado por quem mais joga.',
    ]),
    helpCard('Time Ideal', [
      'O Time Ideal usa jogadores ativos, com cadastro completo e jogos suficientes no clube inteiro.',
      'Cadastro completo significa posi&ccedil;&atilde;o/build, arqu&eacute;tipo e ao menos um PlayStyle.',
      'Modo manual tamb&eacute;m respeita jogadores ativos e cadastro completo.',
    ]),
    helpCard('Trof&eacute;us', [
      'Cadastre t&iacute;tulos do clube com nome do torneio, data, jogo da final, placar e escala&ccedil;&atilde;o.',
      'A final pode ser escolhida a partir das partidas salvas no hist&oacute;rico do clube.',
      'A sala de trof&eacute;us serve para registrar conquistas e alimentar rankings de maiores campe&otilde;es.',
    ]),
    helpCard('Clubes liberados', [
      'A tela Clubes libera quais clubes podem receber novos cadastros de usu&aacute;rios.',
      'Cadastre pelo nome exato do clube no Pro Clubs; o sistema busca o ID na EA e salva a permiss&atilde;o.',
      'Se o clube n&atilde;o estiver liberado, novos jogadores n&atilde;o conseguem criar conta nele.',
    ]),
    helpCard('Configura&ccedil;&otilde;es', [
      'A tela Config permite trocar a foto/logo do clube via Supabase Storage.',
      'Jogadores apenas visualizam a foto; somente admin altera ou remove.',
      'Use PNG, JPG ou WEBP com at&eacute; 2MB.',
    ]),
    helpCard('Usu&aacute;rios e alertas', [
      'Usu&aacute;rios permite promover jogador para admin, rebaixar admin, bloquear, ativar ou excluir contas.',
      'Alertas mostra jogadores sem login, perfis incompletos e logins sem dados de partida.',
      'Essa tela ajuda o admin a manter o elenco limpo e evitar estat&iacute;sticas polu&iacute;das.',
    ]),
    helpCard('Sincroniza&ccedil;&atilde;o e hist&oacute;rico', [
      'A sincroniza&ccedil;&atilde;o busca novos jogos na EA e salva no Supabase sem apagar o hist&oacute;rico antigo.',
      'SQLite e JSON ficam apenas como fallback local; o banco principal persistente &eacute; o Supabase.',
      'Se a EA n&atilde;o devolver jogos em alguma tentativa, o app mant&eacute;m o hist&oacute;rico salvo.',
      'O sync tamb&eacute;m busca o perfil dos jogadores (members/stats) e a temporada do clube (seasonalStats). Os campos novos ficam na coluna data das tabelas do Supabase, sem precisar criar colunas.',
      'Para conferir quais campos a EA est&aacute; mandando, o admin pode abrir /api/admin/ea-raw-sample logado no site: mostra 1 partida, 1 jogador e as estat&iacute;sticas do clube exatamente como vieram da EA.',
    ]),
  ];
  const playerCards = [
    helpCard('Vis&atilde;o Jogador', [
      'Meu Scout abre automaticamente seu jogador pelo usu&aacute;rio/ID FIFA cadastrado.',
      'Seu resumo respeita os filtros selecionados antes de abrir a tela.',
      'Preencha arqu&eacute;tipo e PlayStyles no Meu Scout quando liberado, para ajudar o treinador e o Time Ideal.',
      'Se seus dados n&atilde;o aparecerem, confira com o admin se seu usu&aacute;rio est&aacute; ativo e com nome igual ao Pro Clubs.',
    ]),
  ];
  return `
    <div class="section-title">Ajuda</div>
    <div style="color:var(--text-2);font-size:12px;line-height:1.5;margin-bottom:14px;">
      Guia r&aacute;pido para entender as telas atuais do ClubScout Pro e evitar mistura de filtros, clubes e jogadores.
    </div>
    <div class="rankings-grid">
      ${common.join('')}
      ${(isAdmin() ? adminCards : playerCards).join('')}
    </div>
  `;
}

function renderCadastroJogadores() {
  const players = computePlayersForMatches(DATA.matches || []);
  const fallback = (DATA.players || []).map(p => {
    const base = {...p, favorite_position:p.position, position_counts:{GK:0,DEF:0,MID:0,FWD:0}, games:0};
    const intel = inferPlayerPositionIntel(base);
    return {...base, position:intel.label, position_source:intel.source};
  });
  const rows = (players.length ? players : fallback);
  const rowsHtml = rows.map(p => {
    const profile = profileForPlayer(p.name);
    const intel = inferPlayerPositionIntel(p);
    const selectHtml = manualPositionSelectOptions(profile.manual_position || '');
    const selectedStyles = (profile.playstyles || []).map(normalizePlaystyleName);
    const selectedArchetype = normalizeArchetypeName(profile.archetype || "");
    const ignored = !!(profile.ignored || profile.is_ignored || profile.profile_ignored);
    return `
      <div class="profile-row">
        <div>
          <div class="profile-name">${p.name}</div>
          <div class="profile-meta">EA favorita: ${p.favorite_position || p.position || '?'} - ultimo: ${p.last_match_position || '-'} - sugerida: ${intel.label} (${intel.source}) - ${p.games || 0}j no clube</div>
        </div>
        <select id="prof-pos-${cssSafeId(p.name)}">${selectHtml}</select>
        <select id="prof-arch-${cssSafeId(p.name)}">${archetypeSelectOptions(selectedArchetype)}</select>
        <select id="prof-ps-1-${cssSafeId(p.name)}">${playstyleSelectOptions(selectedStyles[0] || '')}</select>
        <select id="prof-ps-2-${cssSafeId(p.name)}">${playstyleSelectOptions(selectedStyles[1] || '')}</select>
        <select id="prof-ps-3-${cssSafeId(p.name)}">${playstyleSelectOptions(selectedStyles[2] || '')}</select>
        <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
          <label style="display:flex;align-items:center;gap:6px;color:${ignored ? 'var(--red)' : 'var(--text-2)'};font-size:10px;font-weight:800;text-transform:uppercase;letter-spacing:1px;white-space:nowrap;">
            <input id="prof-ignore-${cssSafeId(p.name)}" type="checkbox" ${ignored ? 'checked' : ''}>
            Desconsiderar
          </label>
          <button id="prof-save-${cssSafeId(p.name)}" class="btn-mini" onclick="saveProfileFromRow('${p.name.replace(/'/g, "\'")}')">Salvar</button>
          <span id="prof-status-${cssSafeId(p.name)}" style="display:none;color:var(--green);font-size:11px;font-weight:800;letter-spacing:1px;text-transform:uppercase;">Dados salvos</span>
        </div>
      </div>
    `;
  }).join('');
  return `
    <div class="section-title">Cadastro de Jogadores</div>
    <div style="color:var(--text-2);font-size:12px;margin-bottom:12px;line-height:1.5;">
      O script sugere posição pela posição favorita da EA e pelas posições dos últimos jogos. Se errar, ajuste aqui uma vez e o Time Ideal passa a obedecer. As estat&iacute;sticas continuam sempre só do clube pesquisado.
    </div>
    <div class="profile-list">${rowsHtml}</div>
    ${renderClubUsersAdmin()}
  `;
}

function cssSafeId(value) {
  return String(value || '').replace(/[^a-zA-Z0-9_-]/g, '_');
}

function formatDateTime(value) {
  if (!value) return '-';
  try {
    const d = new Date(value);
    if (Number.isNaN(d.getTime())) return String(value).slice(0, 16);
    return d.toLocaleString('pt-BR', {day:'2-digit', month:'2-digit', year:'numeric', hour:'2-digit', minute:'2-digit'});
  } catch (e) {
    return String(value || '-');
  }
}

function escapeAttr(value) {
  return String(value || '').replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

async function saveProfileFromRow(name) {
  const id = cssSafeId(name);
  const profile = profileForPlayer(name);
  const pos = document.getElementById('prof-pos-' + id)?.value || '';
  const arch = normalizeArchetypeName(document.getElementById('prof-arch-' + id)?.value || '');
  const notes = profile.notes || '';
  const playstyles = [1,2,3].map(i => normalizePlaystyleName(document.getElementById(`prof-ps-${i}-` + id)?.value || '')).filter(Boolean);
  const ignored = !!document.getElementById('prof-ignore-' + id)?.checked;
  const btn = document.getElementById('prof-save-' + id);
  const status = document.getElementById('prof-status-' + id);
  const oldText = btn ? btn.textContent : '';
  try {
    if (btn) { btn.disabled = true; btn.textContent = 'Salvando...'; }
    if (status) { status.style.color = 'var(--green)'; status.style.display = 'none'; status.textContent = ''; }
    await savePlayerProfile(name, pos, arch, notes, playstyles, ignored);
    if (btn) { btn.textContent = 'Salvo!'; }
    if (status) { status.textContent = 'Dados salvos'; status.style.display = 'inline'; }
    setTimeout(() => {
      if (btn) { btn.disabled = false; btn.textContent = oldText || 'Salvar'; }
      if (status) status.style.display = 'none';
    }, 1800);
  } catch (e) {
    if (btn) { btn.disabled = false; btn.textContent = oldText || 'Salvar'; }
    if (status) { status.textContent = 'Erro ao salvar'; status.style.color = 'var(--red)'; status.style.display = 'inline'; }
    alert(e.message);
  }
}

function findPlaystyle(name) {
  const code = normalizePlaystyleName(name);
  return PLAYSTYLE_CATALOG.find(p => p.code === code || p.name === name) || {name: playstyleLabel(name), code, group:'', desc:'Estilo recomendado para complementar a função.'};
}

function findArchetype(name) {
  const code = normalizeArchetypeName(name);
  return ARCHETYPE_CATALOG.find(a => a.code === code || a.name === name) || {name: archetypeLabel(name), code, group:'', desc:'Perfil tático recomendado para a função descrita.'};
}

function uniqueStyleNames(names) {
  const seen = new Set();
  return names.filter(name => {
    if (!name || seen.has(name)) return false;
    seen.add(name);
    return true;
  });
}

function suggestBuildRecipe(position, text) {
  const inputText = String(text || '').trim();
  const t = inputText.toLowerCase();
  const has = (re) => re.test(t);
  const wants = {
    gk: has(/\b(gk|goleiro)\b|reflex|sair do gol|defesa com os pés|defesa com os pes|reposi|mãos|maos/),
    cb: has(/zague|defensor|defesa|marcar|antecip|desarme|xerife|chefia|chefe|cobertura|a[eé]re|cabe[cç]|combate/),
    fullback: has(/lateral|ala|cruz|corredor|linha de fundo|apoio|amplitude/),
    cdm: has(/volante|cdm|cão|cao|protege|marca|roubar|intercept|recupera/),
    creator: has(/cam|meia|criador|armador|passe|assist|maestro|10|achar passe|vis[aã]o/),
    winger: has(/ponta|drible|veloc|1x1|aberto|profundidade|arranque/),
    striker: has(/atac|st|gol|final|chute|artilheiro|matador|pivô|pivo|referencia|referência/),
  };
  let role = 'equilibrado';
  if (inputText) {
    if (wants.cb) role = 'zagueiro';
    else if (wants.cdm) role = 'volante';
    else if (wants.fullback) role = 'lateral';
    else if (wants.creator) role = 'criador';
    else if (wants.winger) role = 'ponta';
    else if (wants.striker) role = 'atacante';
    else if (wants.gk) role = 'goleiro';
  }

  const commonExplain = 'Os números abaixo são metas práticas de atributo, não custo exato de PA. No FC 26, cada Arquétipo tem mínimos/máximos próprios, atributos-chave mais baratos e custo crescente conforme o atributo sobe. Por isso a regra é: primeiro atingir os atributos que liberam/fortalecem a função, depois completar conforto e luxo.';
  const recipes = {
    goleiro: {
      archetype: has(/linha|sair|pé|pe|reposi/) ? 'Sweeper Keeper' : 'Shot Stopper',
      main: ['Footwork','Far Reach','Rush Out'],
      silver: ['Cross Claimer','Far Throw','Relentless','First Touch','Pinged Pass','Long Ball Pass','Press Proven','Aerial Fortress'],
      why: 'Goleiro precisa primeiro defender. Se o texto pede saída, a build vira mais líbero; se não, prioriza reflexo e segurança.',
      attributes: [
        ['Goleiro','Reflexos','92-95','1','Base para defesas rápidas e 1x1.'], ['Goleiro','Alcance/Posicionamento','90-94','1','Ajuda em chutes colocados e bolas cruzadas.'], ['Goleiro','Jogo com os pés','80-86','2','Para repor curto e iniciar jogadas.'], ['Físico','Reação','88-92','2','Melhora resposta em bola viva.'], ['Passe','Passe curto','75-82','3','Só o bastante para não entregar saída.']
      ],
      phases: ['Primeiro suba atributos de defesa de goleiro até 90+.', 'Depois invista em reação e reposição.', 'Só gaste em passe/controle se o time realmente usa saída curta.']
    },
    zagueiro: {
      archetype: 'Boss',
      main: ['Anticipate','Intercept','Block'],
      silver: ['Aerial Fortress','Jockey','Bruiser','Slide Tackle','Relentless','Pinged Pass','Long Ball Pass','Press Proven'],
      why: 'Zagueiro competitivo precisa parar jogada antes do chute, ganhar duelo físico e ainda sair simples quando recuperar a bola.',
      attributes: [
        ['Defesa','Intercept','90-94','1','Corta passe antes de virar chance clara.'], ['Defesa','Cabeceio','90-94','1','Ganha bola aérea defensiva e vira ameaça no escanteio.'], ['Defesa','Noção defensiva','90-94','1','Mantém posicionamento e leitura da linha.'], ['Defesa','Dividida em pé','88-92','1','Desarme principal; não deixe baixo.'], ['Físico','Força','90-95','1','Sustenta contato e disputa corporal.'], ['Físico','Impulsão','88-93','2','Combina com cabeceio para dominar bolas altas.'], ['Físico','Combatividade','88-92','2','Ajuda pressão, choque e recuperação.'], ['Ritmo','Aceleração/Pique','86-90','2','Suficiente para cobrir profundidade sem torrar tudo.'], ['Passe','Passe curto','78-84','3','Saída simples após recuperar.'], ['Passe','Lançamento','80-86','3','Virada e bola longa quando houver tempo.'], ['Controle','Agilidade/Reação','84-90','3','Virar o corpo e responder rápido sem virar build de meia.']
      ],
      phases: ['Feche primeiro Defesa + Força: interceptação, cabeceio, noção defensiva, dividida em pé e força.', 'Depois busque impulsão, combatividade e ritmo até uma faixa segura.', 'Por último, coloque passe curto/lançamento para sair jogando sem sacrificar a identidade defensiva.']
    },
    volante: {
      archetype: has(/box|chegar|ida|volta|motor/) ? 'Engine' : 'Recycler',
      main: ['Intercept','Anticipate','Relentless'],
      silver: ['Pinged Pass','Tiki Taka','Press Proven','Jockey','Bruiser','Long Ball Pass','First Touch','Block'],
      why: 'Volante bom recupera, protege a zaga e entrega limpo. Não adianta roubar se perde a bola no passe seguinte.',
      attributes: [
        ['Defesa','Intercept','88-92','1','Corta passe por dentro.'], ['Defesa','Dividida em pé','86-90','1','Bote seguro.'], ['Passe','Passe curto','84-90','1','Saída limpa sob pressão.'], ['Passe','Visão','82-88','2','Acha passe vertical.'], ['Físico','Fôlego','88-94','1','Mantém pressão o jogo todo.'], ['Físico','Combatividade','86-92','2','Ganha segunda bola.'], ['Controle','Reação','84-90','2','Decide rápido após recuperar.'], ['Ritmo','Aceleração','82-88','3','Para cobrir lados curtos.']
      ],
      phases: ['Primeiro defesa, passe curto e fôlego.', 'Depois visão/reação para acelerar transição.', 'Finalize com ritmo e físico extra.']
    },
    lateral: {
      archetype: 'Marauder',
      main: ['Whipped Pass','Relentless','Quick Step'],
      silver: ['Rapid','Pinged Pass','Tiki Taka','Intercept','Jockey','First Touch','Long Ball Pass','Aerial Fortress'],
      why: 'Lateral precisa repetir corredor: defender, correr, cruzar e voltar. A build deve evitar ficar boa só atacando.',
      attributes: [
        ['Ritmo','Aceleração/Pique','88-92','1','Corredor inteiro.'], ['Físico','Fôlego','90-95','1','Repetição de sprint.'], ['Passe','Cruzamento','84-90','1','Entrega pelo lado.'], ['Defesa','Dividida em pé','82-88','2','Não ser avenida.'], ['Defesa','Intercept','82-88','2','Cortar passe lateral.'], ['Controle','Condução','82-88','2','Avançar sem perder bola.'], ['Passe','Passe curto','80-86','3','Tabela por fora.']
      ],
      phases: ['Priorize ritmo, fôlego e cruzamento.', 'Depois suba defesa básica.', 'Finalize com condução e passe curto.']
    },
    criador: {
      archetype: has(/ritmo|controle|maestro|cm|meio/) ? 'Maestro' : 'Creator',
      main: ['Incisive Pass','Tiki Taka','Press Proven'],
      silver: ['First Touch','Long Ball Pass','Pinged Pass','Technical','Relentless','Inventive','Finesse Shot','Whipped Pass'],
      why: 'Criador precisa receber pressionado, virar o corpo e transformar posse em chance clara.',
      attributes: [
        ['Passe','Visão','88-94','1','Passe que quebra linha.'], ['Passe','Passe curto','88-94','1','Tabela e posse segura.'], ['Passe','Lançamento','84-90','2','Inversão e bola longa.'], ['Controle','Controle de bola','86-92','1','Receber sob pressão.'], ['Controle','Reação','86-92','2','Decidir rápido.'], ['Controle','Agilidade/Equilíbrio','84-90','2','Girar e proteger.'], ['Finalização','Chute de longe','75-84','3','Punir espaço na entrada da área.']
      ],
      phases: ['Primeiro visão, passe curto e controle.', 'Depois reação/agilidade para jogar pressionado.', 'Finalize com lançamento e chute de longe se sobrar PA.']
    },
    ponta: {
      archetype: 'Spark',
      main: ['Rapid','Technical','Quick Step'],
      silver: ['First Touch','Finesse Shot','Whipped Pass','Incisive Pass','Inventive','Relentless','Trickster','Press Proven'],
      why: 'Ponta útil vence 1x1 e decide depois: cruzar, tocar ou finalizar.',
      attributes: [
        ['Ritmo','Aceleração/Pique','90-95','1','Separar do marcador.'], ['Controle','Condução','88-94','1','Carregar em velocidade.'], ['Controle','Agilidade/Equilíbrio','88-94','1','Corte seco e mudança de direção.'], ['Passe','Cruzamento','82-88','2','Bola final pelo lado.'], ['Finalização','Finalização','80-88','2','Atacar diagonal.'], ['Passe','Passe curto','78-84','3','Tabela curta.'], ['Físico','Fôlego','84-90','3','Repetir corrida.']
      ],
      phases: ['Primeiro ritmo e condução.', 'Depois finalização/cruzamento conforme seu lado.', 'Finalize com passe curto e fôlego.']
    },
    atacante: {
      archetype: has(/pivo|refer|alto|cabe/) ? 'Target' : has(/criar|falso|sair da area|sair da área/) ? 'Magician' : 'Finisher',
      main: ['Finesse Shot','Power Shot','First Touch'],
      silver: ['Precision Header','Inventive','Incisive Pass','Rapid','Technical','Press Proven','Acrobatic','Relentless'],
      why: 'Atacante precisa transformar poucas chances em gol e dominar rápido dentro da área.',
      attributes: [
        ['Finalização','Finalização','90-95','1','Chance clara precisa virar gol.'], ['Finalização','Posicionamento','88-94','1','Atacar espaço certo.'], ['Finalização','Força do chute','86-92','1','Finalizar com potência.'], ['Controle','Primeiro toque/controle','84-90','2','Dominar e bater rápido.'], ['Ritmo','Aceleração/Pique','86-92','2','Atacar profundidade.'], ['Físico','Força','78-88','3','Segurar zagueiro se fizer pivô.'], ['Passe','Passe curto','75-82','3','Parede e tabela.']
      ],
      phases: ['Primeiro finalização, posicionamento e força do chute.', 'Depois primeiro toque e ritmo.', 'Só então coloque passe/físico conforme seu estilo.']
    },
    equilibrado: {
      archetype: 'Engine',
      main: ['First Touch','Relentless','Tiki Taka'],
      silver: ['Pinged Pass','Press Proven','Intercept','Quick Step','Technical','Incisive Pass','Long Ball Pass','Finesse Shot'],
      why: 'Quando a descrição está aberta, a build segura é um jogador completo, útil e sem desperdício pesado em atributo de luxo.',
      attributes: [
        ['Controle','Reação','84-90','1','Base universal para responder rápido.'], ['Passe','Passe curto','84-90','1','Não quebrar jogada simples.'], ['Físico','Fôlego','86-92','1','Participar o jogo todo.'], ['Ritmo','Aceleração','84-90','2','Chegar antes no lance.'], ['Defesa','Intercept','78-86','2','Ajudar sem bola.'], ['Controle','Controle de bola','82-88','2','Receber sob pressão.']
      ],
      phases: ['Monte uma base segura: reação, passe curto e fôlego.', 'Depois ajuste ritmo/controle.', 'Por fim especialize conforme a função que o time mais precisa.']
    }
  };

  let recipe = recipes[role] || recipes.equilibrado;
  if (role === 'zagueiro') {
    const wantsChief = has(/chefia|chefe|boss|lider|xerife|comando|capitao|capit[aã]o|organiza/);
    const wantsAerialWall = has(/a[eé]re|area|aereo|altura|cabe[cç]|for[cç]a|combate|fisic|disputa|duelo/);
    const wantsBuildUp = has(/sair jogando|sa[ií]da|constru|passe|lan[cç]amento|virada|bola longa/);
    if (wantsChief) {
      recipe = {...recipe, archetype:'Boss', main:['Anticipate','Intercept','Block'], why:'O texto pede zagueiro de comando. Boss prioriza leitura, organização da linha, interceptação e bloqueio; use físico e cabeceio como sustentação.'};
    } else if (wantsAerialWall) {
      recipe = {...recipe, archetype:'Boss', main:['Aerial Fortress','Anticipate','Bruiser'], why:'O texto descreve um zagueiro forte, líder, dominante em duelos e jogo aéreo. A base correta é Boss/Chefão: comandar a defesa, proteger a área e vencer contato; saída de bola entra como complemento, não como identidade principal.'};
    } else if (wantsBuildUp) {
      recipe = {...recipe, archetype:'Progressor', main:['Anticipate','Pinged Pass','Long Ball Pass'], why:'O texto pede zagueiro que sai jogando. Progressor mantém leitura defensiva, mas investe mais cedo em passe rasteiro forte e bola longa.'};
    }
  }
  const mainNames = uniqueStyleNames(recipe.main).slice(0, 3);
  const silverNames = uniqueStyleNames([...recipe.silver, ...Object.values(recipes).flatMap(r => r.silver)]).filter(x => !mainNames.includes(x)).slice(0, 8);
  const archetype = findArchetype(recipe.archetype);
  return {
    role,
    archetype,
    main: mainNames.map(findPlaystyle),
    silver: silverNames.map(findPlaystyle),
    why: recipe.why,
    attributes: recipe.attributes.map(([group,name,target,priority,reason]) => ({group,name,target,priority,reason})),
    phases: recipe.phases,
    explanation: commonExplain,
    practical: 'Preencha de cima para baixo. Não tente colocar tudo em 95: depois de 88-90 o custo sobe muito. Pare nas faixas alvo, garanta os PlayStyles necessários e use o resto para corrigir fraquezas reais da função.'
  };
}
function suggestPlaystylesLocal(position, text) {
  return suggestBuildRecipe(position, text).main;
}

function runPlaystyleSimulator() {
  const txt = document.getElementById('sim-text')?.value || '';
  const build = suggestBuildRecipe('', txt);
  const mainHtml = build.main.map((p, i) => `<div class="build-card primary">
    <div class="style-card-head">${styleIconHtml(playstyleIcon(p.code || p.name))}<div><div class="style-card-title">${i+1}. ${p.name}</div><div class="style-card-code">Principal/ouro &middot; ${p.code || ''} &middot; ${p.group}</div></div></div>
    <div class="build-card-desc">${p.desc}</div>
  </div>`).join('');
  const silverHtml = build.silver.map((p, i) => `<div class="build-card">
    <div class="style-card-head">${styleIconHtml(playstyleIcon(p.code || p.name), true)}<div><div class="style-card-title">${i+1}. ${p.name}</div><div class="style-card-code">Complementar/prata &middot; ${p.code || ''} &middot; ${p.group}</div></div></div>
    <div class="build-card-desc">${p.desc}</div>
  </div>`).join('');
  const attrHtml = (build.attributes || []).map(a => `<tr>
    <td><span class="scout-pill">${a.group}</span></td>
    <td><strong>${a.name}</strong></td>
    <td><span class="attr-target">${a.target}</span></td>
    <td><span class="attr-priority">P${a.priority}</span></td>
    <td>${a.reason}</td>
  </tr>`).join('');
  const phasesHtml = (build.phases || []).map((p, i) => `<div class="attr-phase"><div class="attr-phase-title">Etapa ${i+1}</div><p>${p}</p></div>`).join('');
  document.getElementById('sim-result').innerHTML = `
    <div class="section-title" style="grid-column:1/-1;margin-top:8px;">Arquétipo recomendado</div>
    <div class="build-card primary" style="grid-column:1/-1;">
      <div class="style-card-head">${styleIconHtml(archetypeIcon(build.archetype.code || build.archetype.name))}<div><div class="style-card-title">${build.archetype.name}</div><div class="style-card-code">${build.archetype.group} &middot; função detectada: ${build.role}</div></div></div>
      <div style="color:var(--text-2);font-size:13px;line-height:1.55;">${build.archetype.desc}</div>
      <div class="build-why">Por que: ${build.why}</div>
    </div>
    <div class="section-title" style="grid-column:1/-1;">3 PlayStyles principais/ouro</div>
    ${mainHtml}
    <div class="section-title" style="grid-column:1/-1;">8 PlayStyles complementares/prata</div>
    ${silverHtml}
    <div class="section-title" style="grid-column:1/-1;">Qualidades alvo</div>
    <div class="build-explain"><strong>Como ler:</strong> ${build.explanation}</div>
    <div class="attr-build-table-wrap"><table class="attr-build-table"><thead><tr><th>Grupo</th><th>Qualidade</th><th>Meta</th><th>Prioridade</th><th>Por que investir</th></tr></thead><tbody>${attrHtml}</tbody></table></div>
    <div class="section-title" style="grid-column:1/-1;">Ordem para gastar os pontos</div>
    <div class="attr-phase-grid">${phasesHtml}</div>
    <div class="build-card" style="grid-column:1/-1;"><div class="style-card-title">Como montar sem desperdiçar PA</div><div class="build-note" style="margin-top:8px;">${build.practical}</div></div>
  `;
}
function renderPlaystyles() {
  const groups = {};
  PLAYSTYLE_CATALOG.forEach(ps => { if (!groups[ps.group]) groups[ps.group] = []; groups[ps.group].push(ps); });
  const legend = Object.entries(groups).map(([group, list]) => `
    <div class="section-title">${group}</div>
    <div class="players-grid">
      ${list.map(ps => `<div class="player-card" style="cursor:default;">
        <div class="style-card-group">${ps.group}</div>
        <div class="style-card-head">${styleIconHtml(playstyleIcon(ps.name))}${styleIconHtml(playstyleIcon(ps.code || ps.name), true)}<div><div class="style-card-title">${ps.name}</div><div class="style-card-code">${ps.code || ''}</div></div></div>
        <div style="color:var(--text-2);font-size:12px;line-height:1.5;">${ps.desc}</div>
      </div>`).join('')}
    </div>
  `).join('');
  const archGroups = {};
  ARCHETYPE_CATALOG.forEach(a => { if (!archGroups[a.group]) archGroups[a.group] = []; archGroups[a.group].push(a); });
  const archetypes = Object.entries(archGroups).map(([group, list]) => `
    <div class="section-title">Arquétipos - ${group}</div>
    <div class="players-grid">
      ${list.map(a => `<div class="player-card" style="cursor:default;">
        <div class="style-card-group">${a.group}</div>
        <div class="style-card-head">${styleIconHtml(archetypeIcon(a.code || a.name))}<div><div class="style-card-title">${a.name}</div><div class="style-card-code">Arquétipo</div></div></div>
        <div style="color:var(--text-2);font-size:12px;line-height:1.5;">${a.desc}</div>
      </div>`).join('')}
    </div>
  `).join('');
  return `
    <div class="section-title">Simulador de Arquétipo, Estilos e Qualidades</div>
    <div style="color:var(--text-2);font-size:12px;margin-bottom:12px;line-height:1.55;">Escreva do jeito que você falaria para um colega: posição, função, pontos fortes desejados e o que o jogador precisa fazer em campo. Exemplo: "zagueiro Boss forte no jogo aéreo, bom desarme, saída simples e força para combate".</div>
    <div class="agenda-form" style="grid-template-columns:repeat(6,1fr);">
      <textarea id="sim-text" style="grid-column:span 6;min-height:92px;" placeholder="Descreva o jogador que você quer montar: zagueiro Boss forte no jogo aéreo e desarme; volante que rouba e passa simples; atacante matador rápido; meia que cria e protege a bola..."></textarea>
      <div class="full"><button type="button" class="btn-primary" onclick="runPlaystyleSimulator()">Sugerir build completo</button></div>
    </div><div id="sim-result" class="build-result-grid"></div>
    <div class="section-title">Legenda de Arquétipos</div>
    <div style="color:var(--text-2);font-size:12px;margin-bottom:12px;line-height:1.5;">Arquétipo é o perfil tático/manual do jogador no seu elenco. Ele ajuda a IA, a análise scout e o Time Ideal a entenderem a função real do jogador, mesmo quando a API da EA erra a posição.</div>
    ${archetypes}
    <div class="section-title">Legenda de Estilos de Jogo do Pro Clubs</div>
    ${legend}
  `;
}

function renderTimeIdeal() {
  const idealOptions = eligibleIdealPlayers();
  const minGames = MIN_IDEAL_GAMES;
  if (!idealOptions.length) {
    return `<div class="empty-state">Nenhum jogador eleg&iacute;vel para montar o time ideal. Cadastre posi&ccedil;&atilde;o, arqu&eacute;tipo e PlayStyles, e use jogadores com pelo menos ${minGames} partidas no clube inteiro.</div>`;
  }

  const team = buildIdealTeamClient(IDEAL_FORMATION);
  const formation = team.formation;
  const players = team.players || [];
  const formations = Object.keys(FORMATION_SLOTS);

  let fieldHtml = '';
  players.forEach((p, idx) => {
    const shirtNo = p.role === 'GK' ? 1 : idx + 1;
    const displayName = p.name.length > 14 ? p.name.slice(0, 14) : p.name;
    fieldHtml += `
      <div class="player-on-field" style="left:${p.x}%;top:${p.y}%;" title="${p.role}: ${p.role_description}">
        <div class="player-jersey ${p.role === 'GK' ? 'gk' : ''}">${shirtNo}</div>
        <div class="player-circle-name">${displayName}</div>
        <div class="player-rating-label">EA ${p.rating}</div>
        <div class="player-role-label">${p.role}</div>
      </div>
    `;
  });
  const manualControls = team.slots.map(slot => `
    <div class="profile-row" style="grid-template-columns:80px 1fr;">
      <div><span class="tag liga">${slot}</span></div>
      <select onchange="setManualLineupPlayer('${slot}', this.value)">
        <option value="">Escolher jogador</option>
        ${idealOptions.map(p => `<option value="${escapeAttr(p.name)}" ${selectedManualName(slot) === p.name ? 'selected' : ''}>${p.name} &middot; ${p.position} &middot; ${p.rating} &middot; ${p.games}J</option>`).join('')}
      </select>
    </div>
  `).join('');

  const listHtml = players.map((p, idx) => `
    <div class="ideal-row" style="display:grid;grid-template-columns:42px 70px 1fr 90px;gap:10px;align-items:center;padding:10px 12px;border-bottom:1px solid var(--border);">
      <div style="color:var(--text-3);font-size:11px;">${String(idx + 1).padStart(2,'0')}</div>
      <div><span class="tag ${p.fit === 'natural' ? 'liga' : p.fit === 'adaptado' ? 'copa' : 'd'}">${p.role}</span></div>
      <div>
        <div style="font-weight:800;">${p.name} <span style="color:var(--green);font-weight:800;">${p.rating}</span></div>
        <div style="color:var(--text-2);font-size:11px;line-height:1.4;">${p.role_description}</div>
        <div style="color:var(--text-3);font-size:10px;margin-top:2px;">Origem: ${p.position} &middot; encaixe: ${p.fit}</div><div style="margin-top:5px;">${profilePlaystyleBadges(p.name)}</div>
      </div>
      <div style="text-align:right;color:var(--text-2);font-size:11px;">score<br><strong style="color:var(--green);">${p.selection_score}</strong></div>
    </div>
  `).join('');

  return `
    <div style="display:flex;gap:10px;align-items:center;justify-content:center;margin-bottom:16px;flex-wrap:wrap;">
      <div class="formation-title" style="margin:0;">${team.formation_name}</div>
      <select onchange="setIdealFormation(this.value)" style="background:var(--bg-card);color:var(--text);border:1px solid var(--green-dim);border-radius:8px;padding:10px 12px;font-weight:700;">
        ${formations.map(f => `<option value="${f}" ${f === formation ? 'selected' : ''}>${f}</option>`).join('')}
      </select>
      <select onchange="setIdealMode(this.value)" style="background:var(--bg-card);color:var(--text);border:1px solid var(--green-dim);border-radius:8px;padding:10px 12px;font-weight:700;">
        <option value="auto" ${IDEAL_MODE === 'auto' ? 'selected' : ''}>Automática</option>
        <option value="manual" ${IDEAL_MODE === 'manual' ? 'selected' : ''}>Manual do treinador</option>
      </select>
      <button class="btn-primary" style="padding:10px 16px;" onclick="renderTab()">Ajustar Melhor 11</button>
      <button class="btn-mini" style="padding:10px 16px;" onclick="exportIdealJpeg()">Exportar JPEG</button>
    </div>
    ${IDEAL_MODE === 'manual' ? `<div class="section-title">Escalação manual do treinador</div><div class="profile-list" style="margin-bottom:18px;">${manualControls}</div>` : ''}

    <div id="idealExportArea" class="formation-wrapper">
      <div class="formation-title">${team.formation_name} &middot; ${players.length}/11 jogadores</div>
      <div class="field">
        <div class="field-line"></div>
        <div class="field-circle"></div>
        <div class="field-spot top"></div>
        <div class="field-spot bottom"></div>
        ${fieldHtml}
      </div>
      <div class="formation-label">${IDEAL_MODE === 'manual' ? 'Escalação manual do treinador' : 'Escolha automática por função, nota e encaixe posicional'}</div>
    </div>

    <div class="section-title">Escalação e Função Tática</div>
    <div style="background:var(--bg-card);border:1px solid var(--border);border-radius:12px;overflow:hidden;margin-bottom:18px;">
      ${listHtml}
    </div>

    ${team.missing_slots.length ? `<div style="color:var(--yellow);font-size:12px;margin-bottom:14px;">Aten&ccedil;&atilde;o: faltou jogador para ${team.missing_slots.join(', ')}. O Time Ideal usa apenas jogadores com cadastro completo e ${minGames}+ partidas no clube inteiro.</div>` : ''}

    <div class="section-title">Análise Tática</div>
    <button class="btn-primary" onclick="analyzeTeam()">Gerar Análise com IA</button>
  `;
}

function renderAdversarios() {
  const results = renderOpponentScouts();
  return `
    ${renderOpponentHistory()}
    <div class="section-title">Próximos Adversários</div>
    <div style="color:var(--text-2);font-size:12px;line-height:1.5;margin-bottom:12px;">Cadastre até 5 clubes rivais para uma leitura rápida: força do time, estilo provável, principais jogadores, pontos fortes/fracos e plano de jogo.</div>
    <div class="opponent-form">
      <input class="opp-scout-input" type="text" placeholder="Clube adversário 1">
      <input class="opp-scout-input" type="text" placeholder="Clube adversário 2">
      <input class="opp-scout-input" type="text" placeholder="Clube adversário 3">
      <input class="opp-scout-input" type="text" placeholder="Clube adversário 4">
      <input class="opp-scout-input" type="text" placeholder="Clube adversário 5">
      <div class="full"><button type="button" class="btn-primary" id="oppScoutBtn" onclick="scoutOpponents()">Analisar adversários</button></div>
    </div>
    <div id="opponentScoutStatus" style="color:var(--text-2);font-size:12px;margin-bottom:10px;"></div>
    <div id="opponentScoutResults" class="opponent-results">${results}</div>
  `;
}

function renderOpponentScouts() {
  if (!OPPONENT_SCOUTS || !OPPONENT_SCOUTS.length) return '<div class="empty-state" style="padding:44px 20px;"><div class="empty-text">Nenhum adversário analisado ainda.</div></div>';
  return OPPONENT_SCOUTS.map(o => {
    if (!o.found) return `<div class="opponent-card"><div class="opponent-name">${escapeAttr(o.name || 'Clube')}</div><div class="empty-text" style="margin-top:6px;">${escapeAttr(o.error || 'Não encontrado')}</div></div>`;
    const s = o.stats || {};
    const top = (o.top_players || []).slice(0, 5).map((p, i) => `${i+1}. ${escapeAttr(p.name)} (${escapeAttr(p.position || '-')}) &middot; nota ${escapeAttr(p.rating)} &middot; ${escapeAttr(p.goals || 0)}G/${escapeAttr(p.assists || 0)}A`).join('<br>') || 'Sem jogadores retornados pela EA';
    const strengths = (o.strengths || []).map(x => `<li>${escapeAttr(x)}</li>`).join('');
    const weaknesses = (o.weaknesses || []).map(x => `<li>${escapeAttr(x)}</li>`).join('');
    return `
      <div class="opponent-card">
        <div class="opponent-head"><div><div class="opponent-name">${escapeAttr(o.name)}</div><div class="opponent-style"><span class="scout-pill">${escapeAttr(o.style)}</span> &middot; ID ${escapeAttr(o.club_id)} &middot; ${escapeAttr(o.platform)}</div></div><div class="opponent-grade"><div class="rank">${escapeAttr(o.rank)}</div><div class="score">${escapeAttr(o.grade)}/100</div></div></div>
        <div class="opponent-table-wrap"><table class="opponent-table"><thead><tr><th>Jogos</th><th>V/E/D</th><th>Win</th><th>Gols</th><th>G/J</th><th>Sofre/J</th><th>Saldo</th><th>Top 5 jogadores</th></tr></thead><tbody><tr><td data-label="Jogos">${escapeAttr(s.matches || 0)}</td><td data-label="V/E/D">${escapeAttr(s.wins || 0)} / ${escapeAttr(s.draws || 0)} / ${escapeAttr(s.losses || 0)}</td><td data-label="Win">${escapeAttr(s.win_rate || 0)}%</td><td data-label="Gols">${escapeAttr(s.goals_for || 0)}-${escapeAttr(s.goals_against || 0)}</td><td data-label="G/J">${escapeAttr(s.goals_per_match || 0)}</td><td data-label="Sofre/J">${escapeAttr(s.goals_against_per_match || 0)}</td><td data-label="Saldo">${escapeAttr(s.goal_diff || 0)}</td><td data-label="Top 5 jogadores">${top}</td></tr></tbody></table></div>
        ${renderOpponentUsers(o)}
        <div class="scout-cols"><div class="scout-box"><h4>Pontos fortes</h4><ul>${strengths}</ul></div><div class="scout-box"><h4>Pontos fracos</h4><ul>${weaknesses}</ul></div><div class="scout-box"><h4>Estratégia sugerida</h4><p>${escapeAttr(o.strategy || '')}</p></div></div>
      </div>`;
  }).join('');
}

function renderOpponentUsers(o) {
  const recent = o.recent_players || [];
  const roster = o.roster || [];
  if (!recent.length && !roster.length) return '';
  const recentRows = recent.map((p, i) => `
    <tr>
      <td data-label="#">${i + 1}</td>
      <td data-label="Usu&aacute;rio"><strong>${escapeAttr(p.name)}</strong></td>
      <td data-label="Posi&ccedil;&atilde;o">${escapeAttr(p.position || '-')}</td>
      <td data-label="Jogos">${escapeAttr(p.apps || 0)}</td>
      <td data-label="Nota">${escapeAttr(p.rating || 0)}</td>
      <td data-label="G/A">${escapeAttr(p.goals || 0)}G / ${escapeAttr(p.assists || 0)}A</td>
      <td data-label="&Uacute;ltimo jogo">${escapeAttr(p.last_date || '-')}</td>
    </tr>`).join('');
  const recentNames = new Set(recent.map(p => String(p.name || '').toLowerCase()));
  const others = roster.filter(p => !recentNames.has(String(p.name || '').toLowerCase()));
  const rosterHtml = others.length
    ? `<div style="color:var(--text-2);font-size:12px;line-height:1.7;margin-top:8px;"><strong style="color:var(--text);">Outros membros do clube:</strong> ${others.map(p => `${escapeAttr(p.name)} <span style="opacity:.6">(${escapeAttr(p.position || '-')}, ${escapeAttr(p.games || 0)}J)</span>`).join(' &middot; ')}</div>`
    : '';
  return `
    <details class="scout-box" style="margin:12px 0;" open>
      <summary style="cursor:pointer;color:var(--green);font-size:11px;text-transform:uppercase;letter-spacing:2px;font-weight:800;">Usu&aacute;rios do advers&aacute;rio &middot; ${escapeAttr(recent.length || roster.length)} jogadores</summary>
      ${recent.length ? `
        <div style="color:var(--text-2);font-size:11px;margin:8px 0;">Quem entrou em campo nos &uacute;ltimos ${escapeAttr(o.recent_matches_count || 0)} jogos deles (liga, copa e amistoso)</div>
        <div class="opponent-table-wrap"><table class="opponent-table">
          <thead><tr><th>#</th><th>Usu&aacute;rio</th><th>Posi&ccedil;&atilde;o</th><th>Jogos</th><th>Nota</th><th>G/A</th><th>&Uacute;ltimo jogo</th></tr></thead>
          <tbody>${recentRows}</tbody>
        </table></div>` : ''}
      ${rosterHtml}
    </details>`;
}

function opponentPlayersInline(m) {
  const ops = (m && m.opponent_players) || [];
  if (!ops.length) return '<span style="opacity:.5">-</span>';
  return ops.map(p => `${escapeAttr(p.name)}${p.goals ? ' <span style="opacity:.7">(' + escapeAttr(p.goals) + 'G)</span>' : ''}`).join(', ');
}

async function scoutOpponents() {
  const names = Array.from(document.querySelectorAll('.opp-scout-input')).map(i => i.value.trim()).filter(Boolean).slice(0, 5);
  const status = document.getElementById('opponentScoutStatus');
  const btn = document.getElementById('oppScoutBtn');
  if (!names.length) { if (status) status.textContent = 'Informe pelo menos um clube adversário.'; return; }
  if (status) status.textContent = 'Buscando clubes na EA e montando scouting...';
  if (btn) { btn.disabled = true; btn.textContent = 'Analisando...'; }
  try {
    const r = await authFetch('/api/opponents/scout', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({names, platform: 'auto'}) });
    if (!r.ok) throw new Error('Erro ao analisar adversários');
    const data = await r.json();
    OPPONENT_SCOUTS = data.opponents || [];
    const target = document.getElementById('opponentScoutResults');
    if (target) target.innerHTML = renderOpponentScouts();
    if (status) status.textContent = `${OPPONENT_SCOUTS.length} adversário(s) analisado(s).`;
  } catch (e) {
    if (status) status.textContent = 'Erro: ' + e.message;
  } finally {
    if (btn) { btn.disabled = false; btn.textContent = 'Analisar adversários'; }
  }
}
async function loadTrophies() {
  try {
    const r = await authFetch('/api/trophies');
    if (!r.ok) throw new Error('Erro ao carregar trofeus');
    const rows = await r.json();
    TROPHIES = Array.isArray(rows) ? rows : [];
  } catch (e) {
    console.warn('[trofeus]', e);
    TROPHIES = [];
  }
}

function trophyMatchById(id) {
  const sid = String(id || '');
  return (DATA && DATA.matches ? DATA.matches : []).find(m => String(m.match_id || m.matchId || '') === sid);
}

function trophiesForPlayer(playerName) {
  const playerKey = normalizePlayerLookup(playerName);
  if (!playerKey) return [];
  return (TROPHIES || []).filter(trophy => {
    const finalMatch = trophyMatchById(trophy.final_match_id);
    return (finalMatch?.players_ratings || []).some(player =>
      normalizePlayerLookup(player.name || player.playername || '') === playerKey
    );
  });
}

function trophyMatchOptions(selected) {
  const selectedId = String(selected || '');
  const matches = (DATA && DATA.matches ? DATA.matches : [])
    .slice()
    .sort((a,b) => Number(b.timestamp || b.match_timestamp || 0) - Number(a.timestamp || a.match_timestamp || 0));
  return matches.map(m => {
    const id = String(m.match_id || m.matchId || '');
    const label = `${matchDisplayDate(m)} - ${m.score || ''} - ${m.opponent || 'Adversario'} - ${m.match_type || ''}`;
    return `<option value="${escapeAttr(id)}" ${selectedId === id ? 'selected' : ''}>${escapeAttr(label)}</option>`;
  }).join('');
}

function filterTrophyMatchOptions(term) {
  const select = document.getElementById('tr-match');
  if (!select) return;
  const clean = (v) => String(v || '')
    .toLowerCase()
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '');
  const q = clean(term);
  Array.from(select.options).forEach((opt, idx) => {
    if (idx === 0) {
      opt.hidden = false;
      return;
    }
    opt.hidden = q ? !clean(opt.textContent).includes(q) : false;
  });
}

function matchResultText(m) {
  if (!m) return '-';
  if (m.result === 'V') return 'Vitoria';
  if (m.result === 'D') return 'Derrota';
  if (m.result === 'E') return 'Empate';
  return m.result || '-';
}

function compactPositionSigla(pos) {
  const p = String(pos || '').trim().toLowerCase();
  if (!p) return '-';
  if (['goalkeeper', 'gk', 'gol', 'goleiro'].includes(p)) return 'GK';
  if (['defender', 'cb', 'lcb', 'rcb', 'lb', 'rb', 'zagueiro', 'defensor'].includes(p)) return 'DEF';
  if (['midfielder', 'cm', 'lcm', 'rcm', 'cdm', 'cam', 'lm', 'rm', 'meia', 'volante'].includes(p)) return 'MEI';
  if (['forward', 'st', 'lst', 'rst', 'cf', 'lw', 'rw', 'atacante', 'ponta'].includes(p)) return 'ATA';
  return p.slice(0, 3).toUpperCase();
}

function proProfileLine(p) {
  const bits = [];
  if (hasStat(p.pro_overall)) bits.push(`OVR ${p.pro_overall}`);
  if (hasStat(p.pro_height)) bits.push(`${p.pro_height} cm`);
  if (p.pro_nationality && !/^\d+$/.test(String(p.pro_nationality))) bits.push(escapeAttr(p.pro_nationality));
  if (p.pro_style && !/^\d+$/.test(String(p.pro_style))) bits.push(escapeAttr(p.pro_style));
  if (hasStat(p.minutes_per_game)) bits.push(`${p.minutes_per_game} min/J`);
  if (!bits.length) return '';
  return `<div style="color:var(--text-2);font-size:11px;margin-top:4px;">${bits.join(' &middot; ')}</div>`;
}

function renderEaClubSeason() {
  const e = (DATA && DATA.stats && DATA.stats.ea_club) || null;
  if (!e) return '';
  const items = [
    ['Skill Rating', e.skill_rating], ['Divis&atilde;o atual', e.current_division], ['Melhor divis&atilde;o', e.best_division],
    ['Pontos na temporada', e.points], ['Pontos ranking', e.ranking_points], ['Temporadas', e.seasons],
    ['Promo&ccedil;&otilde;es', e.promotions], ['Rebaixamentos', e.relegations], ['Perman&ecirc;ncias', e.holds],
    ['T&iacute;tulos', e.titles_won], ['Jogos de playoff', e.games_played_playoff], ['Seq. vit&oacute;rias (EA)', e.win_streak],
    ['Seq. invicta (EA)', e.unbeaten_streak], ['V/E/D temporada', [e.season_wins, e.season_ties, e.season_losses].every(hasStat) ? `${e.season_wins}/${e.season_ties}/${e.season_losses}` : null],
  ].filter(([, v]) => v !== null && v !== undefined && v !== '');
  if (!items.length) return '';
  return `<div class="section-title">&#127942; Clube na EA (temporada)</div>
    <div class="stats-grid">${items.map(([l, v]) => miniGeneralCard(l, v)).join('')}</div>`;
}

function renderTeamVolume(matches) {
  const withStats = (matches || []).filter(m => m.team_stats && m.opponent_team_stats);
  if (!withStats.length) return '';
  const avg = (side, key) => {
    const vals = withStats.map(m => m[side] && m[side][key]).filter(hasStat).map(Number);
    return vals.length ? +(vals.reduce((a, b) => a + b, 0) / vals.length).toFixed(1) : null;
  };
  const rows = [['Chutes/J','shots'], ['Passes/J','passes_made'], ['Pass%','pass_pct'], ['Desarmes/J','tackles_made'], ['Des%','tackle_pct'], ['Defesas/J','saves']];
  return `<div class="section-title">&#9878;&#65039; N&oacute;s x advers&aacute;rios (m&eacute;dia de ${withStats.length} jogos com dados da EA)</div>
    <div class="stats-grid">${rows.map(([l, k]) => {
      const a = avg('team_stats', k), b = avg('opponent_team_stats', k);
      if (a === null && b === null) return '';
      return miniGeneralCard(l, `${a ?? 'N/D'} x ${b ?? 'N/D'}`, (a ?? 0) >= (b ?? 0) ? 'green' : 'red');
    }).join('')}</div>`;
}

function matchExtraStatsHtml(m) {
  const t = m.team_stats, o = m.opponent_team_stats;
  const players = (m.players_ratings || []).filter(p => hasStat(p.seconds_played) || hasStat(p.goals_conceded) || hasStat(p.ea_score));
  if (!t && !o && !players.length && !Number(m.winner_by_dnf || 0)) return '';
  const rows = [['Chutes','shots'], ['Passes','passes_made'], ['Pass%','pass_pct'], ['Desarmes','tackles_made'], ['Des%','tackle_pct'], ['Defesas','saves'], ['Vermelhos','red']];
  let html = '<div style="margin-top:16px;">';
  if (Number(m.winner_by_dnf || 0)) html += '<p style="color:var(--yellow);"><strong>Partida decidida por abandono (DNF) segundo a EA.</strong></p>';
  if (t || o) {
    html += `<h3>Time x advers&aacute;rio</h3><table class="history-table"><thead><tr><th></th><th>N&oacute;s</th><th>${escapeAttr(m.opponent || 'Advers&aacute;rio')}</th></tr></thead><tbody>
      ${rows.map(([l, k]) => `<tr><td>${l}</td><td>${t && hasStat(t[k]) ? t[k] : 'N/D'}</td><td>${o && hasStat(o[k]) ? o[k] : 'N/D'}</td></tr>`).join('')}
    </tbody></table>`;
  }
  if (players.length) {
    html += `<h3 style="margin-top:12px;">Dados extras por jogador</h3><table class="history-table"><thead><tr><th>Jogador</th><th>Min</th><th>Parado</th><th>Gols sofr.</th><th>Score EA</th><th>Saiu antes</th></tr></thead><tbody>
      ${players.map(p => `<tr><td>${escapeAttr(p.name)}</td>
        <td>${hasStat(p.seconds_played) ? Math.round(p.seconds_played / 60) : 'N/D'}</td>
        <td>${hasStat(p.seconds_idle) ? Math.round(p.seconds_idle / 60) + ' min' : 'N/D'}</td>
        <td>${hasStat(p.goals_conceded) && normalizePlayerFamily(p.pos) === 'GK' ? p.goals_conceded : '-'}</td>
        <td>${hasStat(p.ea_score) ? p.ea_score : 'N/D'}</td>
        <td>${Number(p.left_early || 0) ? 'Sim' : ''}</td></tr>`).join('')}
    </tbody></table>`;
  }
  return html + '</div>';
}

function compactMatchSummaryHtml(m, opts = {}) {
  const club = (DATA && DATA.club && DATA.club.name) || 'Nosso clube';
  const opponent = m.opponent || 'Adversario';
  const sortPlayers = list => (list || [])
    .slice()
    .sort((a,b) => Number(b.rating || 0) - Number(a.rating || 0))
    .slice(0, 11);
  const players = sortPlayers(m.players_ratings);
  const oppPlayers = sortPlayers(m.opponent_players);
  const buildRows = list => list.map((p, i) => `
    <tr>
      <td>${i + 1}</td>
      <td><strong>${escapeAttr(p.name || '-')}</strong>${p.mom ? '<div class="tag liga" style="margin-top:4px;">MOM</div>' : ''}</td>
      <td>${escapeAttr(compactPositionSigla(p.pos || p.position))}</td>
      <td><strong class="compact-rating">${escapeAttr(p.rating ?? '-')}</strong></td>
      <td><strong class="compact-count">${escapeAttr(p.goals || 0)}</strong></td>
      <td><strong class="compact-count">${escapeAttr(p.assists || 0)}</strong></td>
      <td><strong class="compact-count">${escapeAttr(p.saves || p.defesas || p.defenses || 0)}</strong></td>
    </tr>
  `).join('');
  const rows = buildRows(players);
  const oppRows = buildRows(oppPlayers);
  const avgRating = list => list.length ? (list.reduce((a, p) => a + Number(p.rating || 0), 0) / list.length).toFixed(2) : '-';
  const teamTable = (title, bodyRows, list, emptyMsg) => `
    <div style="min-width:0;">
      <div style="display:flex;justify-content:space-between;align-items:baseline;gap:8px;margin-bottom:6px;">
        <div style="font-weight:900;color:var(--green);font-size:13px;text-transform:uppercase;overflow-wrap:anywhere;">${escapeAttr(title)}</div>
        <div style="color:var(--text-2);font-size:11px;white-space:nowrap;">M&eacute;dia EA <strong style="color:var(--text);">${escapeAttr(avgRating(list))}</strong></div>
      </div>
      <div style="overflow-x:auto;">
        <table class="history-table compact-match-table" style="font-size:12px;">
          <thead><tr><th>#</th><th>Jogador</th><th>Pos</th><th>EA</th><th>G</th><th>A</th><th>DEF</th></tr></thead>
          <tbody>${bodyRows || `<tr><td colspan="7">${emptyMsg}</td></tr>`}</tbody>
        </table>
      </div>
    </div>`;
  const time = matchDisplayTime(m);
  const score = m.score || `${m.goals_for || 0}-${m.goals_against || 0}`;
  const matchId = m.match_id || m.matchId || '-';
  const ignored = isIgnoredMatch(m);
  const status = ignored ? 'Desconsiderada' : (isQuitMatch(m) ? 'Quitada' : 'Valida');
  const adminAction = isAdmin() ? `
    <button class="btn-mini ${ignored ? '' : 'danger'}" onclick="toggleIgnoredMatch('${escapeAttr(matchId)}', ${ignored ? 'false' : 'true'})" type="button">
      ${ignored ? 'RECONSIDERAR' : 'DESCONSIDERAR'}
    </button>
  ` : '';
  const trophyLine = opts.trophy ? `<div style="color:var(--yellow);font-weight:800;margin-bottom:8px;">${escapeAttr(opts.trophy.tournament_name || '')}${opts.trophy.season ? ' &middot; ' + escapeAttr(opts.trophy.season) : ''}</div>` : '';
  return `
    <div class="trophy-print-card" style="width:min(980px,100%);margin:0 auto;background:#050805;border:1px solid var(--green-dim);border-radius:16px;padding:18px;color:var(--text);box-shadow:0 0 30px rgba(0,255,115,.14);">
      <div style="display:flex;justify-content:space-between;gap:10px;align-items:flex-start;">
        <div style="min-width:0;">
          <div class="section-title" style="margin:0 0 8px;">SUMULA COMPACTA DA PARTIDA</div>
          ${trophyLine}
          <div style="font-size:clamp(20px,3.5vw,34px);font-weight:900;color:var(--green);line-height:1.05;word-break:normal;overflow-wrap:anywhere;">${escapeAttr(club)} X ${escapeAttr(opponent)}</div>
          <div style="font-size:clamp(42px,8vw,70px);font-weight:900;color:var(--green);line-height:1;margin-top:12px;">${escapeAttr(score)}</div>
        </div>
        <div style="display:flex;gap:8px;flex-wrap:wrap;justify-content:flex-end;">
          ${adminAction}
          <button class="btn-mini" onclick="downloadTrophyImage()" type="button">GERAR JPEG</button>
        </div>
      </div>
      <div style="height:1px;background:var(--border);margin:16px 0;"></div>
      <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:8px;margin-bottom:14px;">
        <div class="detail-stat"><div class="l">Data</div><div class="v" style="font-size:16px;color:var(--text);">${escapeAttr(matchDisplayDate(m))}</div></div>
        ${time && time !== '--:--' ? `<div class="detail-stat"><div class="l">Horario</div><div class="v" style="font-size:16px;color:var(--text);">${escapeAttr(time)}</div></div>` : ''}
        <div class="detail-stat"><div class="l">Tipo</div><div class="v" style="font-size:16px;color:var(--text);">${escapeAttr(m.match_type || '-')}</div></div>
        <div class="detail-stat"><div class="l">Status</div><div class="v" style="font-size:16px;color:var(--text);">${status}</div></div>
        <div class="detail-stat"><div class="l">Resultado</div><div class="v" style="font-size:16px;color:var(--text);">${matchResultText(m)}</div></div>
        <div class="detail-stat"><div class="l">ID da partida</div><div class="v" style="font-size:13px;color:var(--text);word-break:break-all;">${escapeAttr(matchId)}</div></div>
      </div>
      <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:14px;">
        ${teamTable(club, rows, players, 'Sem dados dos jogadores.')}
        ${teamTable(opponent, oppRows, oppPlayers, 'Escala&ccedil;&atilde;o do rival indispon&iacute;vel para esta partida (s&oacute; aparece em jogos sincronizados depois da atualiza&ccedil;&atilde;o).')}
      </div>
      <div style="display:flex;justify-content:space-between;gap:10px;margin-top:12px;color:var(--text-2);font-size:12px;">
        <div>MOM: <strong style="color:var(--green);">${escapeAttr(m.mom || '-')}</strong> - EA ${escapeAttr(m.mom_rating || '-')}</div>
        <div>ClubScout Pro</div>
      </div>
    </div>
  `;
}

function showCompactMatchSummary(matchId) {
  const sid = String(matchId || '');
  const m = (DATA && DATA.matches ? DATA.matches : []).find(x => String(x.match_id || x.matchId || '') === sid);
  if (!m) return;
  document.getElementById('modalContent').innerHTML = compactMatchSummaryHtml(m);
  document.getElementById('modal').classList.add('active');
}

async function toggleIgnoredMatch(matchId, ignored) {
  try {
    const r = await authFetch('/api/matches/' + encodeURIComponent(matchId) + '/ignored', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ignored})
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || data.error || 'Erro ao salvar status da partida');

    const updated = data.match || {};
    if (DATA && Array.isArray(DATA.matches)) {
      DATA.matches = DATA.matches.map(m => {
        const id = String(m.match_id || m.matchId || '');
        if (id !== String(matchId)) return m;
        return {
          ...m,
          ...updated,
          ignored,
          is_ignored: ignored,
          desconsiderada: ignored,
          manual_status: ignored ? 'desconsiderada' : ''
        };
      });
    }
    render();
    showCompactMatchSummary(matchId);
  } catch (e) {
    alert('Erro: ' + e.message);
  }
}

async function downloadTrophyImage() {
  const target = document.querySelector('.trophy-print-card');
  if (!target) return;
  try {
    if (typeof html2canvas === 'undefined') throw new Error('Biblioteca de exportacao ainda nao carregou');
    const canvas = await html2canvas(target, {backgroundColor:'#050805', scale:2, useCORS:true});
    const a = document.createElement('a');
    a.href = canvas.toDataURL('image/jpeg', 0.94);
    a.download = 'sumula-clubscout.jpg';
    a.click();
  } catch (e) {
    alert('Erro ao gerar JPEG: ' + e.message);
  }
}

function renderTrofeus() {
  const form = isAdmin() ? `
    <div class="section-title">NOVO TROFEU</div>
    <form class="agenda-form" onsubmit="saveTrophy(event)" style="grid-template-columns:repeat(6,1fr);">
      <input id="tr-name" type="text" placeholder="Nome do torneio" required style="grid-column:span 2;">
      <input id="tr-season" type="text" placeholder="Temporada" style="grid-column:span 1;">
      <select id="tr-type" style="grid-column:span 1;">
        <option value="copa">Copa</option>
        <option value="liga">Liga</option>
        <option value="amistoso">Amistoso</option>
        <option value="torneio">Torneio</option>
      </select>
      <input id="tr-formation" type="text" placeholder="Formacao" style="grid-column:span 2;">
      <input id="tr-match-search" type="text" placeholder="Filtrar final por data, adversario ou placar" style="grid-column:span 6;" oninput="filterTrophyMatchOptions(this.value)">
      <select id="tr-match" required style="grid-column:span 6;">
        <option value="">Escolha a partida da final em todo o historico salvo</option>
        ${trophyMatchOptions('')}
      </select>
      <textarea id="tr-notes" placeholder="Observacoes"></textarea>
      <div class="full"><button type="submit" class="btn-primary">SALVAR TROFEU</button></div>
    </form>
    <div id="trophyStatus" class="empty-text"></div>
  ` : '';

  const cards = !TROPHIES.length ? `
    <div class="empty-state" style="padding:44px 20px;"><div class="empty-text">Nenhum trofeu cadastrado ainda.</div></div>
  ` : TROPHIES.map(t => {
    const m = trophyMatchById(t.final_match_id) || {};
    const opponent = m.opponent || 'Adversario';
    const score = m.score || '-';
    return `
      <div class="stat-card" style="text-align:left;cursor:pointer;" onclick="showTrophyDetails('${escapeAttr(t.id)}')">
        <div class="section-title" style="margin:0 0 10px;">${escapeAttr(t.tournament_name || 'Trofeu')}</div>
        <div style="font-size:38px;font-weight:900;color:var(--green);line-height:1;">${escapeAttr(score)}</div>
        <div class="empty-text" style="margin-top:8px;">Final: ${escapeAttr((DATA && DATA.club && DATA.club.name) || 'Nosso clube')} x ${escapeAttr(opponent)}</div>
        <div class="empty-text">${escapeAttr(matchDisplayDate(m))}${t.season ? ' &middot; ' + escapeAttr(t.season) : ''}</div>
        <div style="margin-top:12px;display:flex;gap:8px;flex-wrap:wrap;">
          <button class="btn-mini" type="button" onclick="event.stopPropagation();showTrophyDetails('${escapeAttr(t.id)}')">Ver final</button>
          ${isAdmin() ? `<button class="btn-mini danger" type="button" onclick="event.stopPropagation();deleteTrophy('${escapeAttr(t.id)}')">Excluir</button>` : ''}
        </div>
      </div>
    `;
  }).join('');

  return `
    ${form}
    <div class="section-title">SALA DE TROFEUS</div>
    <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:14px;">
      ${cards}
    </div>
  `;
}

async function saveTrophy(ev) {
  ev.preventDefault();
  const status = document.getElementById('trophyStatus');
  const body = {
    tournament_name: document.getElementById('tr-name')?.value.trim(),
    season: document.getElementById('tr-season')?.value.trim() || null,
    trophy_type: document.getElementById('tr-type')?.value || 'copa',
    final_match_id: document.getElementById('tr-match')?.value,
    formation: document.getElementById('tr-formation')?.value.trim() || null,
    notes: document.getElementById('tr-notes')?.value.trim() || null,
  };
  if (!body.tournament_name || !body.final_match_id) return;
  try {
    const r = await authFetch('/api/trophies', {
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify(body)
    });
    if (!r.ok) {
      const d = await r.json().catch(() => ({detail:'Erro ao salvar'}));
      throw new Error(d.detail || 'Erro ao salvar');
    }
    if (status) status.textContent = 'Trofeu salvo.';
    await loadTrophies();
    renderTab();
  } catch (e) {
    if (status) status.innerHTML = `<span style="color:var(--red);">${escapeAttr(e.message)}</span>`;
  }
}

async function deleteTrophy(id) {
  if (!confirm('Excluir este trofeu?')) return;
  try {
    const r = await authFetch('/api/trophies/' + id, {method:'DELETE'});
    if (!r.ok) throw new Error('Erro ao excluir');
    await loadTrophies();
    renderTab();
  } catch (e) {
    alert(e.message);
  }
}

function showTrophyDetails(id) {
  const trophy = TROPHIES.find(t => String(t.id) === String(id));
  if (!trophy) return;
  const m = trophyMatchById(trophy.final_match_id);
  if (!m) {
    document.getElementById('modalContent').innerHTML = '<p style="color:var(--red);">Partida da final nao encontrada no historico carregado.</p>';
    document.getElementById('modal').classList.add('active');
    return;
  }
  document.getElementById('modalContent').innerHTML = compactMatchSummaryHtml(m, {trophy});
  document.getElementById('modal').classList.add('active');
}

function renderAgenda() {
  return `
    <div class="section-title">✏️ ${AGENDA_EDIT_ID ? 'Editar Agendamento' : 'Novo Agendamento'}</div>
    <form class="agenda-form" onsubmit="saveAgenda(event)">
      <input id="ag-opp" type="text" placeholder="Adversário" required style="grid-column: span 3;">
      <input id="ag-date" type="date" required style="grid-column: span 2;">
      <input id="ag-time" type="time" style="grid-column: span 1;">
      <select id="ag-type" style="grid-column: span 2;">
        <option value="liga">Liga</option>
        <option value="copa">Copa</option>
        <option value="amistoso">Amistoso</option>
      </select>
      <input id="ag-loc" type="text" placeholder="Local (opcional)" style="grid-column: span 4;">
      <textarea id="ag-notes" placeholder="Observações (opcional)"></textarea>
      <div class="full">
        ${AGENDA_EDIT_ID ? '<button type="button" class="btn-mini" onclick="cancelAgendaEdit()">Cancelar</button>' : ''}
        <button type="submit" class="btn-primary" style="padding:8px 18px;">${AGENDA_EDIT_ID ? 'Salvar Alterações' : 'Adicionar'}</button>
      </div>
    </form>
    <div class="section-title">📅 Próximos Jogos</div>
    <div id="agenda-list" class="agenda-list">${renderAgendaList()}</div>
  `;
}

function renderAgendaList() {
  if (!AGENDA.length) {
    return '<div class="empty-state" style="padding:40px 20px;"><div class="empty-text">Nenhum jogo agendado ainda.</div></div>';
  }
  const meses = ['JAN','FEV','MAR','ABR','MAI','JUN','JUL','AGO','SET','OUT','NOV','DEZ'];
  return AGENDA.map(a => {
    const d = new Date(a.match_date + 'T00:00:00');
    const dia = d.getDate();
    const mes = meses[d.getMonth()];
    const hora = a.match_time || '--:--';
    return `
      <div class="agenda-row">
        <div class="agenda-date">
          <div class="d">${dia}</div>
          <div class="m">${mes}</div>
        </div>
        <div class="agenda-info">
          <div class="opp">VS ${a.opponent}</div>
          <div class="meta">${hora} &middot; <span class="tag ${a.match_type}">${a.match_type}</span> ${a.location ? '&middot; ' + a.location : ''}</div>
          ${a.notes ? '<div class="meta" style="margin-top:4px;">✍️ ' + a.notes + '</div>' : ''}
        </div>
        <button class="btn-mini" onclick="editAgenda(${a.id})">Editar</button>
        <button class="btn-mini danger" onclick="deleteAgenda(${a.id})">Excluir</button>
      </div>
    `;
  }).join('');
}

async function loadAgenda() {
  try {
    const r = await authFetch('/api/agenda');
    AGENDA = await r.json();
  } catch (e) {
    AGENDA = [];
  }
}

function editAgenda(id) {
  const a = AGENDA.find(x => x.id === id);
  if (!a) return;
  AGENDA_EDIT_ID = id;
  renderTab();
  setTimeout(() => {
    document.getElementById('ag-opp').value = a.opponent;
    document.getElementById('ag-date').value = a.match_date;
    document.getElementById('ag-time').value = a.match_time || '';
    document.getElementById('ag-type').value = a.match_type || 'liga';
    document.getElementById('ag-loc').value = a.location || '';
    document.getElementById('ag-notes').value = a.notes || '';
    window.scrollTo({top: 0, behavior: 'smooth'});
  }, 50);
}

function cancelAgendaEdit() {
  AGENDA_EDIT_ID = null;
  if (!isAdmin()) {
    document.querySelectorAll('.tab').forEach(el => {
      if (['JOGADORES','COMPARAR','CADASTRO','ALERTAS','CONFIG','USUÁRIOS','USUARIOS'].includes((el.textContent || '').trim())) el.remove();
    });
  }
  renderTab();
}

async function saveAgenda(ev) {
  ev.preventDefault();
  const body = {
    opponent: document.getElementById('ag-opp').value.trim(),
    match_date: document.getElementById('ag-date').value,
    match_time: document.getElementById('ag-time').value || null,
    match_type: document.getElementById('ag-type').value,
    location: document.getElementById('ag-loc').value.trim() || null,
    notes: document.getElementById('ag-notes').value.trim() || null,
  };
  if (!body.opponent || !body.match_date) return;
  try {
    const url = AGENDA_EDIT_ID ? `/api/agenda/${AGENDA_EDIT_ID}` : '/api/agenda';
    const method = AGENDA_EDIT_ID ? 'PUT' : 'POST';
    const r = await authFetch(url, {
      method,
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body)
    });
    if (!r.ok) throw new Error('Erro ao salvar');
    AGENDA_EDIT_ID = null;
    await loadAgenda();
    renderTab();
  } catch (e) {
    alert('Erro: ' + e.message);
  }
}

async function deleteAgenda(id) {
  if (!confirm('Excluir este agendamento?')) return;
  try {
    await authFetch('/api/agenda/' + id, {method: 'DELETE'});
    await loadAgenda();
    renderTab();
  } catch (e) {
    alert('Erro: ' + e.message);
  }
}

function showMatchDetails(matchId) {
  const m = DATA.matches.find(x => String(x.match_id) === String(matchId));
  if (!m) return;
  document.getElementById('modalContent').innerHTML = compactMatchSummaryHtml(m) + matchExtraStatsHtml(m);
  document.getElementById('modal').classList.add('active');
  return;
  const players = [...(m.players_ratings || [])].sort((a,b) => Number(b.sofi_rating || b.rating || 0) - Number(a.sofi_rating || a.rating || 0));
  const clubName = (DATA && DATA.club && DATA.club.name) ? DATA.club.name : 'Nosso time';
  const resultLabel = m.result === 'V' ? 'Vitoria' : m.result === 'E' ? 'Empate' : 'Derrota';
  const matchDate = matchDisplayDate(m);
  const matchTime = matchDisplayTime(m);
  const compactPlayers = players.slice(0, 11);
  const reportHtml = `
    <div class="match-report">
      <div class="match-report-head">
        <div class="team-name">${escapeAttr(clubName)}</div>
        <div class="score-box">
          <div class="score">${escapeAttr(m.score || `${m.goals_for || 0}-${m.goals_against || 0}`)}</div>
          <div class="result ${String(m.result || '').toLowerCase()}">${resultLabel}</div>
        </div>
        <div class="team-name right">VS ${escapeAttr(String(m.opponent || '').toUpperCase())}</div>
      </div>
      <div class="match-report-meta">
        <span>${escapeAttr(matchDate)}</span>
        <span>${escapeAttr(matchTime)}</span>
        <span>${escapeAttr(m.match_type || '-')}</span>
        <span class="id">ID ${escapeAttr(m.match_id || '-')}</span>
      </div>
      <div class="match-report-sub">
        MOM: ${escapeAttr(m.mom || 'N/A')}${m.mom_rating ? ' - ' + escapeAttr(m.mom_rating) : ''} &middot; ${compactPlayers.length}/11 jogadores
      </div>
      <div class="match-report-players">
        ${compactPlayers.map((p, idx) => `<div class="report-player">
          <span class="n">${idx + 1}</span>
          <span class="name">${escapeAttr(p.name || '-')}</span>
          <span class="pos">${escapeAttr(p.pos || '-')}</span>
          <span class="ga">G${escapeAttr(p.goals || 0)} A${escapeAttr(p.assists || 0)}</span>
          <span class="grade">${escapeAttr(p.sofi_rating ?? p.rating ?? '-')}</span>
        </div>`).join('')}
      </div>
    </div>`;
  document.getElementById('modalContent').innerHTML = reportHtml;
  document.getElementById('modal').classList.add('active');
  return;
  const positives = [];
  const negatives = [];
  if (m.result === 'V') positives.push('Resultado positivo e eficiência para vencer o confronto.');
  if (m.goals_for >= 3) positives.push(`Bom volume ofensivo: ${m.goals_for} gols marcados.`);
  if (m.goals_against === 0) positives.push('Clean sheet coletivo: defesa não sofreu gols.');
  if (players.some(p => Number(p.sofi_rating || 0) >= 8)) positives.push('Houve destaque individual com nota Sofi acima de 8.');
  if (m.result === 'D') negatives.push('Resultado negativo: revisar tomada de decisão e transições.');
  if (m.goals_against >= 3) negatives.push(`Atenção defensiva: ${m.goals_against} gols sofridos.`);
  if (players.some(p => Number(p.red || 0) > 0)) negatives.push('Cartão vermelho impactou o desempenho coletivo.');
  if (players.filter(p => Number(p.rating || 0) < 6).length) negatives.push('Jogadores com nota EA abaixo de 6 indicam oscilação individual.');
  if (!positives.length) positives.push('Partida equilibrada, sem ponto positivo dominante nos dados disponíveis.');
  if (!negatives.length) negatives.push('Sem alerta grave nos dados disponíveis.');

  let html = `
    <h2>VS ${String(m.opponent || '').toUpperCase()}</h2>
    ${isQuitMatch(m) ? '<p><strong>Status:</strong> Quitada automaticamente (maioria com nota EA abaixo de 6)</p>' : '<p><strong>Status:</strong> V&aacute;lida</p>'}
    <p><strong>Resultado:</strong> ${m.result === 'V' ? 'Vitória' : m.result === 'E' ? 'Empate' : 'Derrota'} (${m.score})</p>
    <p><strong>Data:</strong> ${m.date} &middot; <strong>Tipo:</strong> ${m.match_type} &middot; <strong>ID:</strong> ${m.match_id}</p>
    <div class="analytics-cards" style="margin:14px 0;">
      <div class="analytics-card"><div class="v">${m.goals_for}</div><div class="l">Gols Pró</div></div>
      <div class="analytics-card"><div class="v">${m.goals_against}</div><div class="l">Gols Contra</div></div>
      <div class="analytics-card"><div class="v">${players.length}</div><div class="l">Jogadores</div></div>
      <div class="analytics-card"><div class="v">${m.mom_rating || '-'}</div><div class="l">Nota MOM</div></div>
    </div>
    <h3>Resumo</h3>
    <p><strong>MOM:</strong> ${m.mom || 'N/A'}${m.mom_rating ? ' &middot; ' + m.mom_rating : ''}</p>
    <h3>Pontos positivos</h3><ul>${positives.map(x => `<li>${x}</li>`).join('')}</ul>
    <h3>Pontos negativos</h3><ul>${negatives.map(x => `<li>${x}</li>`).join('')}</ul>
    <h3>Notas dos jogadores</h3>
    <div class="match-player-cards">
      ${players.map((p, idx) => `<div class="match-player-card">
        <div class="mp-top"><span class="mp-rank">${idx + 1}</span><strong>${p.name}</strong><span class="sofi">${p.sofi_rating ?? p.rating}</span></div>
        <div class="mp-meta">${p.pos || '-'} &middot; EA ${p.rating ?? '-'}${p.mom ? ' &middot; MOM' : ''}</div>
        <div class="mp-grid">
          <span>G <b>${p.goals || 0}</b></span><span>A <b>${p.assists || 0}</b></span><span>Chu <b>${p.shots || 0}</b></span>
          <span>Pass <b>${p.pass_pct || 0}%</b></span><span>Des <b>${p.tackles_made || 0}</b></span><span>D% <b>${p.tackle_pct || 0}%</b></span>
        </div>
      </div>`).join('')}
    </div>
    <div class="match-table-wrap">
    <table class="history-table match-history-table">
      <thead><tr><th>#</th><th>Jogador</th><th>Pos</th><th>Sofi</th><th>EA</th><th>G</th><th>A</th><th>Chu</th><th>Pass%</th><th>Des%</th><th>Des</th><th>Def</th><th>SG</th><th>Verm</th><th>MOM</th></tr></thead>
      <tbody>
        ${players.map((p, idx) => `<tr>
          <td>${idx + 1}</td><td><strong>${p.name}</strong></td><td>${p.pos || '-'}</td><td><span class="sofi">${p.sofi_rating ?? p.rating}</span></td><td>${p.rating ?? '-'}</td>
          <td>${p.goals || 0}</td><td>${p.assists || 0}</td><td>${p.shots || 0}</td><td>${p.pass_pct || 0}%</td><td>${p.tackle_pct || 0}%</td><td>${p.tackles_made || 0}</td>
          <td>${p.saves || 0}</td><td>${p.clean_sheet || 0}</td><td>${p.red || 0}</td><td>${p.mom ? 'Sim' : ''}</td>
        </tr>`).join('')}
      </tbody>
    </table>
  </div>`;
  document.getElementById('modalContent').innerHTML = html;
  document.getElementById('modal').classList.add('active');
}

async function analyzePlayer(name) {
  document.getElementById('modalContent').innerHTML = '<div class="loading"><div class="spinner"></div> Analisando jogador com IA...</div>';
  document.getElementById('modal').classList.add('active');
  
  try {
    const r = await authFetch(`/api/ai/player?player_name=${encodeURIComponent(name)}&match_type=${encodeURIComponent(CURRENT_MATCH_TYPE)}&period=${encodeURIComponent(CURRENT_PERIOD)}&match_status=${encodeURIComponent(CURRENT_MATCH_STATUS)}`, { method: 'POST' });
    const data = await r.json();
    document.getElementById('modalContent').innerHTML = renderMarkdown(data.analysis);
  } catch (e) {
    document.getElementById('modalContent').innerHTML = `<p style="color:var(--red);">Erro: ${e.message}</p>`;
  }
}

async function showPlayerDetail(name) {
  const mc = document.getElementById('modalContent');
  mc.innerHTML = '<div class="loading"><div class="spinner"></div> Carregando analytics...</div>';
  document.getElementById('modal').classList.add('active');
  const scopedSummary = findScopedPlayerSummary(name);
  const scopedHistory = filteredHistoryForPlayer(name);
  try {
    // Os títulos são vinculados à súmula da final e sempre pertencem ao clube atual.
    await loadTrophies();
    const r = await authFetch('/api/player/' + encodeURIComponent(name) + '/analytics?match_type=' + encodeURIComponent(CURRENT_MATCH_TYPE) + '&period=' + encodeURIComponent(CURRENT_PERIOD) + '&match_status=' + encodeURIComponent(CURRENT_MATCH_STATUS));
    if (!r.ok) throw new Error('Não encontrado ou sem dados suficientes');
    const data = mergeScopedAnalytics(await r.json(), scopedSummary, scopedHistory);
    mc.innerHTML = renderPlayerDetailHTML(data);
    setTimeout(() => renderPlayerCharts(data), 80);
  } catch (e) {
    if (scopedSummary && scopedHistory.length) {
      const data = buildScopedAnalyticsFallback(scopedSummary, scopedHistory, e.message);
      mc.innerHTML = renderPlayerDetailHTML(data);
      setTimeout(() => renderPlayerCharts(data), 80);
    } else {
      mc.innerHTML = `<p style="color:var(--red);">Erro: ${e.message}</p>`;
    }
  }
}

function heatColor(v) {
  const alpha = 0.08 + Math.min(0.82, Number(v || 0) * 0.82);
  return `rgba(0,255,115,${alpha})`;
}

function renderHeatmap(heatmap) {
  const z = (heatmap && heatmap.zones) || {};
  const labels = [
    ['att_left','Ataque E'], ['att_center','Ataque C'], ['att_right','Ataque D'],
    ['mid_left','Meio E'], ['mid_center','Meio C'], ['mid_right','Meio D'],
    ['def_left','Defesa E'], ['def_center','Defesa C'], ['def_right','Defesa D'],
  ];
  return `
    <div class="heatmap-wrap">
      <div class="heatmap-field">
        ${labels.map(([key, label]) => `<div class="heat-zone" style="background:${heatColor(z[key])}">${label}</div>`).join('')}
      </div>
      <div class="mini-insights">
        <div class="mini-insight"><div class="k">Perfil</div><div class="v">${heatmap?.profile || '-'}</div></div>
        <div class="mini-insight"><div class="k">Leitura</div><div class="v">Quanto mais verde, maior a presença estimada naquela zona.</div></div>
        <div class="analytics-note">${heatmap?.disclaimer || 'Mapa estimado por perfil estatístico.'}</div>
      </div>
    </div>`;
}

function matchLine(m) {
  if (!m) return '<div class="mini-insight"><div class="v">Sem dados</div></div>';
  return `<div class="mini-insight"><div class="k">${matchDisplayDate(m)} &middot; ${m.match_type}</div><div class="v">VS ${m.opponent} &middot; ${m.result} ${m.score} &middot; Sofi ${m.sofi_rating} &middot; EA ${m.rating}</div></div>`;
}

function plainScoutSummary(text) {
  return String(text || '')
    .replace(/#{1,6}\s*/g, '')
    .replace(/\*\*/g, '')
    .replace(/^-\s*/gm, '')
    .split('\n')
    .map(x => x.trim())
    .filter(Boolean)
    .slice(0, 3)
    .join(' ');
}

function renderPlayerDetailHTML(data) {
  const p = data.player;
  const h = data.history || [];
  const avg = data.display_averages || data.averages || {};
  const totals = data.display_totals || data.totals || {};
  const adv = data.advanced || {};
  const rank = data.ranking || {};
  const cmp = data.team_comparison || {};
  const trend = data.trend || {};
  const safeName = p.name.replace(/'/g, "\\'");
  const radar = adv.radar || {};
  const profile = profileForPlayer(p.name);
  const playerTrophies = trophiesForPlayer(p.name);
  const psBadges = (profile.playstyles || []).map(x => `<span class="tag liga" style="margin-right:6px;">${playstyleIcon(x)} ${x}</span>`).join('');
  const detailedGames = Number(data.detail_games ?? data.games_with_history ?? h.length ?? 0) || h.length || 0;
  const clubTotalGames = Number(data.club_total_games ?? p.ea_global_games ?? p.games ?? detailedGames) || detailedGames;
  const participationPerGame = detailedGames ? (((Number(totals.goals || 0) + Number(totals.assists || 0)) / detailedGames).toFixed(2)) : '0';
  const shotsPerGoal = Number(totals.goals || 0) > 0 ? (Number(totals.shots || 0) / Number(totals.goals || 1)).toFixed(2) : 'N/D';
  const gkApps = Number(p.position_counts?.GK || h.filter(x => normalizePlayerFamily(x.position) === 'GK').length || 0);
  const totalSuffix = data.uses_member_totals && isFullPlayerScope() ? ` &middot; ${clubTotalGames} jogos no clube (totais EA)` : '';
  const gamesLine = `${detailedGames} partidas no filtro (${activeScopeLabel()})${totalSuffix} &middot; ranking ${rank.rating_rank_label || '-'} &middot; tend&ecirc;ncia ${trend.status || '-'}`;
  return `
    <div class="player-detail">
      <div class="analytics-hero">
        <div>
          <h2>${p.name} <span class="pos-tag">${p.position}</span></h2>
          <div style="color:var(--text-2);font-size:13px;">${gamesLine}</div>
          ${psBadges ? `<div style="margin-top:8px;">${psBadges}</div>` : ''}
          <div class="analytics-note" style="margin-top:8px;">${plainScoutSummary(data.scout_report || '').slice(0, 360)}</div>
        </div>
        <div class="analytics-score"><div class="num">${adv.analytic_score || 0}</div><div class="lab">Analítica</div></div>
      </div>

      <div class="analytics-cards">
        <div class="analytics-card"><div class="v">${avg.rating || '-'}</div><div class="l">Média EA</div></div>
        <div class="analytics-card"><div class="v">${avg.sofi_rating || '-'}</div><div class="l">Média Sofi</div></div>
        <div class="analytics-card"><div class="v">${adv.analytic_score || 0}</div><div class="l">Final</div></div>
        <div class="analytics-card"><div class="v">${totals.goals || 0}</div><div class="l">Gols</div></div>
        <div class="analytics-card"><div class="v">${totals.assists || 0}</div><div class="l">Assist</div></div>
        <div class="analytics-card"><div class="v">${(totals.goals || 0) + (totals.assists || 0)}</div><div class="l">G+A</div></div>
        <div class="analytics-card"><div class="v" style="color:var(--yellow);">🏆 ${playerTrophies.length}</div><div class="l">Troféus pelo Clube</div></div>
        <div class="analytics-card"><div class="v">${avg.goals_per_game || 0}</div><div class="l">G/J</div></div>
        <div class="analytics-card"><div class="v">${avg.assists_per_game || 0}</div><div class="l">A/J</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(totals.shots)}</div><div class="l">Chutes</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(avg.shots_per_game)}</div><div class="l">Chu/J</div></div>
        <div class="analytics-card"><div class="v">${shotsPerGoal}</div><div class="l">Finaliz./Gol</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(Number(totals.shots || 0) > 0 ? (Number(totals.goals || 0) / Number(totals.shots || 1)) * 100 : 0, "%")}</div><div class="l">Conversão</div></div>
        <div class="analytics-card"><div class="v">${participationPerGame}</div><div class="l">Part./J</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(totals.passes)}</div><div class="l">Passes</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(avg.passes_per_game)}</div><div class="l">Passes/J</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(avg.pass_pct, "%")}</div><div class="l">Pass%</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(totals.tackles)}</div><div class="l">Desarmes</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(avg.tackle_pct, "%")}</div><div class="l">Des%</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(avg.tackles_per_game)}</div><div class="l">Des/J</div></div>
        <div class="analytics-card"><div class="v">${gkApps > 0 ? (totals.saves || 0) : 'N/D'}</div><div class="l">Defesas (GK)</div></div>
        <div class="analytics-card"><div class="v">${gkApps > 0 ? (avg.saves_per_game || 0) : 'N/D'}</div><div class="l">Def/J (GK)</div></div>
        <div class="analytics-card"><div class="v">${totals.moms || 0}</div><div class="l">MOMs</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(avg.mom_per_game)}</div><div class="l">MOM/J</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(avg.win_rate, "%")}</div><div class="l">Vitórias</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(avg.unbeaten_rate, "%")}</div><div class="l">Invicto</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(avg.points_per_game)}</div><div class="l">Pontos/J</div></div>
        <div class="analytics-card"><div class="v">${fmtStat(avg.regularity_pct, "%")}</div><div class="l">Nota 7+</div></div>
        <div class="analytics-card"><div class="v">${adv.regularity || 0}%</div><div class="l">Regularidade</div></div>
        <div class="analytics-card"><div class="v">${adv.consistency || 0}</div><div class="l">Consist.</div></div>
        <div class="analytics-card"><div class="v">${adv.offensive_impact || 0}</div><div class="l">Impacto Of.</div></div>
        <div class="analytics-card"><div class="v">${adv.defensive_impact || 0}</div><div class="l">Impacto Def.</div></div>
        <div class="analytics-card"><div class="v">${adv.clutch_score || 0}</div><div class="l">Clutch</div></div>
        <div class="analytics-card"><div class="v">${adv.risk || 0}</div><div class="l">Risco</div></div>
        <div class="analytics-card"><div class="v">${totals.red_cards || 0}</div><div class="l">Vermelhos</div></div>
      </div>

      <div class="analytics-grid">
        <div class="chart-box"><div class="chart-title">Evolução EA</div><canvas id="ratingChart" width="420" height="210"></canvas></div>
        <div class="chart-box"><div class="chart-title">Evolução Sofi</div><canvas id="sofiChart" width="420" height="210"></canvas></div>
        <div class="chart-box"><div class="chart-title">Gols por partida</div><canvas id="goalsChart" width="420" height="210"></canvas></div>
        <div class="chart-box"><div class="chart-title">Assistências por partida</div><canvas id="assistsChart" width="420" height="210"></canvas></div>
        <div class="chart-box wide"><div class="chart-title">Radar técnico</div><canvas id="radarChart" width="860" height="310"></canvas></div>
      </div>

      <div class="section-title">Mapa de Calor Estimado</div>
      ${renderHeatmap(data.heatmap)}

      <div class="section-title">Melhor / Pior / Tendência</div>
      <div class="mini-insights" style="grid-template-columns:repeat(2,1fr);display:grid;">
        ${matchLine(data.best_match)}
        ${matchLine(data.worst_match)}
        <div class="mini-insight"><div class="k">Contra quem mais performou</div><div class="v">${data.best_opponent ? `${data.best_opponent.opponent} &middot; ${data.best_opponent.avg_sofi}` : '-'}</div></div>
        <div class="mini-insight"><div class="k">Contra quem menos performou</div><div class="v">${data.worst_opponent ? `${data.worst_opponent.opponent} &middot; ${data.worst_opponent.avg_sofi}` : '-'}</div></div>
        <div class="mini-insight"><div class="k">Comparação elenco</div><div class="v">Rating vs média: ${cmp.player_vs_team_rating || 0} &middot; G/J vs média: ${cmp.player_vs_team_goals_per_game || 0}</div></div>
        <div class="mini-insight"><div class="k">Avançadas</div><div class="v">Ofensivo ${adv.offensive_impact || 0} &middot; Defensivo ${adv.defensive_impact || 0} &middot; Risco ${adv.risk || 0}</div></div>
      </div>

      <div class="section-title">Relatório Scout Offline</div>
      <div class="analytics-note">${renderMarkdown(data.scout_report || '')}</div>

      <div class="section-title" style="margin-top:18px;">Partidas do filtro atual &middot; ${activeScopeLabel()} (${h.length})</div>
      ${h.length === 0 ? '<div style="color:var(--text-2);padding:20px;text-align:center;">Nenhuma partida com participação registrada.</div>' : `
      <table class="history-table">
        <thead><tr><th>Data</th><th>Tipo</th><th>Adversário</th><th>Resultado</th><th>Pos</th><th>Sofi</th><th>EA</th><th>G</th><th>A</th><th>Chu</th><th>Pass%</th><th>Des%</th><th>Des</th><th>Def</th><th>SG</th><th>Verm</th><th>MOM</th></tr></thead>
        <tbody>
          ${h.map(x => `<tr>
            <td>${x.date}</td><td><span class="tag ${x.match_type}">${x.match_type}</span></td><td>${x.opponent}</td>
            <td><span class="tag ${x.result.toLowerCase()}">${x.result} ${x.score}</span></td><td>${x.position}</td>
            <td><span class="sofi">${x.sofi_rating}</span></td><td>${x.rating}</td><td>${x.goals}</td><td>${x.assists}</td><td>${x.shots}</td><td>${x.pass_pct}%</td><td>${x.tackle_pct}%</td><td>${x.tackles_made || 0}</td><td>${x.saves || 0}</td><td>${x.clean_sheet || 0}</td><td>${x.red || 0}</td><td>${x.mom ? '⭐' : ''}</td>
          </tr>`).join('')}
        </tbody>
      </table>`}

      <div style="margin-top:18px;display:flex;gap:8px;">
        <button class="btn-primary" style="padding:8px 18px;" onclick="analyzePlayer('${safeName}')">🤖 Analisar com IA</button>
      </div>
    </div>`;
}

function renderPlayerCharts(data) {
  if (!window.Chart) return;
  if (window.PLAYER_CHARTS) { window.PLAYER_CHARTS.forEach(ch => { try { ch.destroy(); } catch(e) {} }); }
  window.PLAYER_CHARTS = [];
  const s = data.series || [];
  const labels = s.map(x => (x.date || '').slice(0,5) + ' ' + (x.opponent || '').slice(0,8));
  const grid = 'rgba(255,255,255,0.08)';
  const ticks = '#888';
  const green = '#00FF73';
  const yellow = '#ffaa00';
  const red = '#ff3344';
  const common = {responsive:false, maintainAspectRatio:false, animation:false, plugins:{legend:{display:false}}, scales:{x:{ticks:{color:ticks, maxRotation:45, minRotation:0}, grid:{color:grid}}, y:{ticks:{color:ticks}, grid:{color:grid}}}};
  const make = (id, type, values, color, extra={}) => {
    const el = document.getElementById(id);
    if (!el) return;
    const chart = new Chart(el, {type, data:{labels, datasets:[{data:values, borderColor:color, backgroundColor: color + '66', tension:0.35, fill:type==='line'?false:true}]}, options:{...common, ...extra}});
    window.PLAYER_CHARTS.push(chart);
  };
  make('ratingChart', 'line', s.map(x => x.rating || 0), green, {scales:{...common.scales, y:{min:0,max:10,ticks:{color:ticks},grid:{color:grid}}}});
  make('sofiChart', 'line', s.map(x => x.sofi_rating || 0), yellow, {scales:{...common.scales, y:{min:0,max:10,ticks:{color:ticks},grid:{color:grid}}}});
  make('goalsChart', 'bar', s.map(x => x.goals || 0), green);
  make('assistsChart', 'bar', s.map(x => x.assists || 0), yellow);
  const radar = data.advanced?.radar || {};
  const radarEl = document.getElementById('radarChart');
  if (radarEl) { const radarChart = new Chart(radarEl, {type:'radar', data:{labels:Object.keys(radar), datasets:[{data:Object.values(radar), borderColor:green, backgroundColor:'rgba(0,255,115,0.22)', pointBackgroundColor:green}]}, options:{responsive:false, maintainAspectRatio:false, animation:false, scales:{r:{min:0,max:100, ticks:{display:false}, grid:{color:grid}, angleLines:{color:grid}, pointLabels:{color:ticks}}}, plugins:{legend:{display:false}}}}); window.PLAYER_CHARTS.push(radarChart); }
}
function generateTeamAnalysisClient(team) {
  const nl = String.fromCharCode(10);
  const players = team.players || [];
  const lines = players.map(p => `- **${p.role}** - ${p.name} (EA ${p.rating}, ${p.position}, encaixe ${p.fit})`).join(nl);
  const byRole = {GK:0, DEF:0, MID:0, FWD:0};
  players.forEach(p => { byRole[p.family] = (byRole[p.family] || 0) + 1; });
  const avg = players.length ? (players.reduce((sum,p) => sum + Number(p.rating || 0), 0) / players.length).toFixed(2) : '-';
  const improvised = players.filter(p => p.fit === 'improvisado');
  const adapted = players.filter(p => p.fit === 'adaptado');
  const missing = team.missing_slots || [];
  return [
    `## Time Ideal - Formação ${team.formation}`,
    '',
    '### Escalação',
    lines || '- Nenhum jogador disponível no filtro atual.',
    '',
    '### Leitura do elenco',
    `A escalação acima usa exatamente o time que está no campinho agora, com estat&iacute;sticas somente do clube/filtro atual e respeitando posições manuais salvas no Cadastro. Média EA do XI: **${avg}**.`,
    '',
    '### Distribuição',
    `- Goleiros: ${byRole.GK || 0}`,
    `- Defensores: ${byRole.DEF || 0}`,
    `- Meio-campistas: ${byRole.MID || 0}`,
    `- Atacantes: ${byRole.FWD || 0}`,
    '',
    '### Pontos fortes',
    '- Escolha baseada em nota média, encaixe por função e desempenho no clube pesquisado.',
    '- Jogadores naturais foram priorizados nas posições mais sensíveis, especialmente GK e zaga.',
    '- Ajustes manuais têm prioridade sobre a posição favorita da EA.',
    '',
    '### Alertas',
    missing.length ? '- Faltou jogador compatível para: ' + missing.join(', ') : '- Nenhuma posição ficou sem jogador compatível.',
    adapted.length ? '- Adaptados: ' + adapted.map(p => `${p.name} em ${p.role}`).join(', ') : '- Sem adaptações relevantes.',
    improvised.length ? '- Improvisados: ' + improvised.map(p => `${p.name} em ${p.role}`).join(', ') : '- Sem improvisos críticos.',
    '',
    '### Recomendação prática',
    'Use essa formação se quiser preservar encaixe e nota média. Se algum jogador aparecer fora da função real, corrija na aba **Cadastro**; essa correção passa a valer no campinho e nesta análise.'
  ].join(nl);
}

async function analyzeTeam() {
  document.getElementById('modalContent').innerHTML = '<div class="loading"><div class="spinner"></div> Gerando análise do time ideal...</div>';
  document.getElementById('modal').classList.add('active');
  try {
    const team = buildIdealTeamClient(IDEAL_FORMATION);
    document.getElementById('modalContent').innerHTML = renderMarkdown(generateTeamAnalysisClient(team));
  } catch (e) {
    document.getElementById('modalContent').innerHTML = `<p style="color:var(--red);">Erro: ${e.message}</p>`;
  }
}

function renderMarkdown(md) {
  if (!md) return '';
  let html = String(md);
  if (html.includes('<h2>') || html.includes('<h3>') || html.includes('<p>') || html.includes('<ul>')) {
    return html
      .replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>')
      .replace(/\n/g, '<br>');
  }
  html = html
    .replace(/^### (.+)$/gm, '<h3>$1</h3>')
    .replace(/^## (.+)$/gm, '<h2>$1</h2>')
    .replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>')
    .replace(/^- (.+)$/gm, '<li>$1</li>')
    .replace(/(<li>.*?<\/li>)/gs, '<ul>$1</ul>')
    .replace(/\n\n/g, '</p><p>')
    .replace(/^([^<\n].+)$/gm, '<p>$1</p>')
    .replace(/<p><\/p>/g, '');
  return html;
}

function closeModal() {
  document.getElementById('modal').classList.remove('active');
}

async function importLocalHistoryToServer() {
  try {
    if (!DATA || !DATA.club) return;
    const localMatches = loadLocalMatchHistory(DATA.club);
    const merged = mergeMatchHistoryForClub(DATA.club, localMatches, DATA.matches || []);
    if (!merged.length) return;
    await authFetch('/api/import-history', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({club: DATA.club, matches: merged, players: DATA.players || []})
    });
  } catch (e) {
    console.warn('Nao conseguiu importar historico local antes da sync', e);
  }
}
async function startSync() {
  const progress = document.getElementById('syncProgress');
  const log = document.getElementById('syncLog');
  const fill = document.getElementById('syncFill');
  const stepEl = document.getElementById('syncStep');
  
  progress.classList.add('active');
  log.innerHTML = '';
  fill.style.width = '0%';
  
  if (DATA && DATA.club && DATA.matches) saveLocalMatchHistory(DATA.club, DATA.matches);
  await importLocalHistoryToServer();
  const clubName = ((AUTH_USER && AUTH_USER.clube) || (DATA && DATA.club && DATA.club.name) || '').trim();
  if (!clubName) { stepEl.textContent = 'Clube do usuário não encontrado'; return; }
  const evt = new EventSource('/api/sync-stream?club_name=' + encodeURIComponent(clubName) + '&access_token=' + encodeURIComponent(AUTH_TOKEN));
  
  evt.onmessage = (e) => {
    try {
      const data = JSON.parse(e.data);
      
      if (data.msg) {
        log.innerHTML += `<div class="sync-log-line">${data.msg}</div>`;
        log.scrollTop = log.scrollHeight;
      }
      
      if (data.step && data.total) {
        const pct = (data.step / data.total) * 100;
        fill.style.width = pct + '%';
        stepEl.textContent = `Etapa ${data.step} de ${data.total}`;
      }
      
      if (data.done) {
        evt.close();
        if (data.success) {
          stepEl.textContent = '✅ Concluído!';
          fill.style.width = '100%';
          setTimeout(async () => {
            progress.classList.remove('active');
            const profileBackup = {...(PLAYER_PROFILES || {})};
            try { saveLocalPlayerProfiles(); } catch (e) {}
            await loadData();
            protectDataMatchHistory();
            PLAYER_PROFILES = {...loadLocalPlayerProfiles(), ...profileBackup, ...(DATA?.player_profiles || {}), ...(PLAYER_PROFILES || {})};
            if (DATA) DATA.player_profiles = {...PLAYER_PROFILES};
            saveLocalPlayerProfiles();
            render();
          }, 1500);
        } else if (data.error) {
          stepEl.textContent = `❌ Erro: ${data.error}`;
        }
      }
    } catch (err) {
      console.error(err);
    }
  };
  
  evt.onerror = () => {
    evt.close();
    stepEl.textContent = '❌ Conexão perdida';
  };
}

async function startSilentSync() {
  const btn = document.getElementById('myScoutSyncBtn');
  const oldText = btn ? btn.textContent : '';
  try {
    if (btn) { btn.disabled = true; btn.textContent = 'Sincronizando...'; }
    if (DATA && DATA.club && DATA.matches) saveLocalMatchHistory(DATA.club, DATA.matches);
    await importLocalHistoryToServer();
    const clubName = ((DATA && DATA.club && DATA.club.name) || (AUTH_USER && AUTH_USER.clube) || '').trim();
    if (!clubName) throw new Error('Clube não encontrado para sincronizar');
    await new Promise((resolve, reject) => {
      const evt = new EventSource('/api/sync-stream?club_name=' + encodeURIComponent(clubName) + '&access_token=' + encodeURIComponent(AUTH_TOKEN));
      evt.onmessage = (e) => {
        try {
          const data = JSON.parse(e.data);
          if (data.done) {
            evt.close();
            if (data.success) resolve(data);
            else reject(new Error(data.error || 'Erro ao sincronizar'));
          }
        } catch (err) {
          evt.close();
          reject(err);
        }
      };
      evt.onerror = () => {
        evt.close();
        reject(new Error('Conexão perdida durante a sincronização'));
      };
    });
    const profileBackup = {...(PLAYER_PROFILES || {})};
    try { saveLocalPlayerProfiles(); } catch (e) {}
    await loadData();
    protectDataMatchHistory();
    PLAYER_PROFILES = {...loadLocalPlayerProfiles(), ...profileBackup, ...(DATA?.player_profiles || {}), ...(PLAYER_PROFILES || {})};
    if (DATA) DATA.player_profiles = {...PLAYER_PROFILES};
    saveLocalPlayerProfiles();
    render();
    setTimeout(() => {
      CURRENT_TAB = 'meu-scout';
      render();
    }, 50);
  } catch (e) {
    alert('Erro ao sincronizar: ' + e.message);
  } finally {
    const btn2 = document.getElementById('myScoutSyncBtn');
    if (btn2) { btn2.disabled = false; btn2.textContent = oldText || 'Sincronizar'; }
  }
}
document.addEventListener('keydown', e => {
  if (e.key === 'Escape') closeModal();
});

initAuth();
</script>
</body>
</html>"""


# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":
    import uvicorn
    print("\n" + "="*60)
    print(f"  {APP_NAME}")
    print("="*60)
    print(f"  🌐 Acesse:  http://localhost:8000")
    print(f"  📚 Docs:    http://localhost:8000/docs")
    print(f"  💾 Cache:   {JSON_CACHE}")
    print(f"  🗄️  Banco:   {DB_FILE}")
    print("="*60 + "\n")
    
    uvicorn.run(app, host="0.0.0.0", port=8000)



































































































































































