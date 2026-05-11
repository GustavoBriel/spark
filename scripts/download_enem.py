"""Baixa os Microdados do ENEM 2023 do site do INEP.

ATENÇÃO: o download é volumoso (~700 MB compactado, ~3 GB descompactado).
Para a demonstração didática deste projeto, a amostra **sintética** já
basta (veja `scripts/gerar_amostra_sintetica.py`) e roda em segundos.
Rode este script apenas se quiser trabalhar com os dados reais do INEP.

Para rodar:
    python scripts/download_enem.py
"""

from __future__ import annotations

import os
import sys
import zipfile

# UTF-8 no console (Windows usa cp1252 por padrão)
for _s in (sys.stdout, sys.stderr):
    if hasattr(_s, "reconfigure"):
        try:
            _s.reconfigure(encoding="utf-8")
        except Exception:
            pass

import requests  # noqa: E402
from rich.progress import (  # noqa: E402
    BarColumn,
    DownloadColumn,
    Progress,
    TextColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)

URL = "https://download.inep.gov.br/microdados/microdados_enem_2023.zip"
RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOWNLOAD_DIR = os.path.join(RAIZ, "dados")
ZIP_PATH = os.path.join(DOWNLOAD_DIR, "microdados_enem_2023.zip")
CSV_DESTINO = os.path.join(DOWNLOAD_DIR, "MICRODADOS_ENEM_2023.csv")


def baixar() -> None:
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)
    print(f"Baixando de {URL}")
    print(f"  destino: {ZIP_PATH}")
    print(f"  tamanho aproximado: ~700 MB\n")

    with requests.get(URL, stream=True, timeout=60) as r:
        r.raise_for_status()
        total = int(r.headers.get("Content-Length", 0))
        with Progress(
            TextColumn("[bold blue]{task.description}"),
            BarColumn(),
            DownloadColumn(),
            TransferSpeedColumn(),
            TimeRemainingColumn(),
        ) as progress:
            task = progress.add_task("baixando", total=total)
            with open(ZIP_PATH, "wb") as f:
                for chunk in r.iter_content(chunk_size=64 * 1024):
                    if chunk:
                        f.write(chunk)
                        progress.advance(task, len(chunk))
    print(f"\n✓ Download concluído: {ZIP_PATH}")


def descompactar() -> None:
    print("\nDescompactando…")
    with zipfile.ZipFile(ZIP_PATH, "r") as z:
        membros = z.namelist()
        csv_member = next(
            (
                m
                for m in membros
                if m.upper().endswith(".CSV") and "MICRODADOS_ENEM" in m.upper()
            ),
            None,
        )
        if csv_member is None:
            print("❌ Não consegui localizar o CSV principal dentro do ZIP.")
            print(f"   Conteúdo (primeiros 5): {membros[:5]}")
            sys.exit(1)

        print(f"  extraindo {csv_member}\n  → {CSV_DESTINO}")
        with z.open(csv_member) as src, open(CSV_DESTINO, "wb") as dst:
            while True:
                chunk = src.read(64 * 1024)
                if not chunk:
                    break
                dst.write(chunk)
    tamanho_gb = os.path.getsize(CSV_DESTINO) / (1024**3)
    print(f"✓ Descompactação concluída: {CSV_DESTINO}")
    print(f"  tamanho: {tamanho_gb:.2f} GB")


def main() -> None:
    if os.path.exists(CSV_DESTINO):
        print(f"⚠ {CSV_DESTINO} já existe.")
        resposta = input("Sobrescrever? [s/N] ").strip().lower()
        if resposta != "s":
            print("Abortando.")
            return
    if not os.path.exists(ZIP_PATH):
        baixar()
    else:
        print(f"Reaproveitando ZIP já baixado: {ZIP_PATH}")
    descompactar()
    print()
    print("Próximo passo — gerar a amostra de 100k linhas:")
    print("  python scripts/preparar_amostra.py")


if __name__ == "__main__":
    main()
