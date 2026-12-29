"""Rodar com: python test_pipeline.py"""
import tempfile
import zipfile
from pathlib import Path

import pandas as pd

from pipeline import CNPJDataPipeline

with tempfile.TemporaryDirectory() as pasta:
    # "fax" vazio no primeiro arquivo e preenchido no segundo: o que antes descartava linhas
    for i, fax in enumerate(["", "0123"]):
        linha = [""] * 30
        linha[0], linha[11], linha[20], linha[26] = f"0000000{i}", "0111301", "0003", fax
        with zipfile.ZipFile(Path(pasta) / f"Estabelecimentos{i}.zip", "w") as z:
            z.writestr(f"K{i}.ESTABELE", ";".join(f'"{v}"' for v in linha) + "\n")
    for nome in ["Qualificacoes", "Naturezas"]:
        with zipfile.ZipFile(Path(pasta) / f"{nome}.zip", "w") as z:
            z.writestr("dados", '"05";"Teste"\n')

    CNPJDataPipeline(pasta, pasta).executar_pipeline()

    df = pd.read_parquet(Path(pasta) / "estabelecimentos.parquet")
    assert df["cnpj_basico"].tolist() == ["00000000", "00000001"]
    assert df["fax"].tolist() == [None, "0123"]
    assert set(df["municipio"]) == {"0003"} and set(df["cnae_fiscal_principal"]) == {"0111301"}
    for tipo in ["qualificacoes", "naturezas"]:
        assert pd.read_parquet(Path(pasta) / f"{tipo}.parquet")["codigo"].tolist() == ["05"]

print("ok")
