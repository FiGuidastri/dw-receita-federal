import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path
from typing import Dict, List
import logging
from tqdm import tqdm

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


class CNPJDataPipeline:
    """
    Pipeline para processar dados abertos do CNPJ:
    - Agrupa os ZIPs por tipo (empresas, estabelecimentos, etc.)
    - Lê os CSVs direto dos ZIPs (em chunks) e grava Parquet (1 arquivo por tipo)
    - Gera relatório de saída
    (Sem qualquer deduplicação)
    """

    def __init__(self, pasta_zip: str, pasta_parquet: str):
        self.pasta_zip = Path(pasta_zip)
        self.pasta_parquet = Path(pasta_parquet)

        self.pasta_parquet.mkdir(exist_ok=True, parents=True)

        # Schemas das tabelas conforme metadados
        self.schemas = self._definir_schemas()

    def _definir_schemas(self) -> Dict:
        """Define os schemas de cada tipo de arquivo"""
        return {
            "empresas": {
                "colunas": [
                    "cnpj_basico",
                    "razao_social",
                    "natureza_juridica",
                    "qualificacao_responsavel",
                    "capital_social",
                    "porte_empresa",
                    "ente_federativo_responsavel",
                ],
            },
            "estabelecimentos": {
                "colunas": [
                    "cnpj_basico",
                    "cnpj_ordem",
                    "cnpj_dv",
                    "identificador_matriz_filial",
                    "nome_fantasia",
                    "situacao_cadastral",
                    "data_situacao_cadastral",
                    "motivo_situacao_cadastral",
                    "nome_cidade_exterior",
                    "pais",
                    "data_inicio_atividade",
                    "cnae_fiscal_principal",
                    "cnae_fiscal_secundaria",
                    "tipo_logradouro",
                    "logradouro",
                    "numero",
                    "complemento",
                    "bairro",
                    "cep",
                    "uf",
                    "municipio",
                    "ddd_1",
                    "telefone_1",
                    "ddd_2",
                    "telefone_2",
                    "ddd_fax",
                    "fax",
                    "correio_eletronico",
                    "situacao_especial",
                    "data_situacao_especial",
                ],
            },
            "socios": {
                "colunas": [
                    "cnpj_basico",
                    "identificador_socio",
                    "nome_socio",
                    "cnpj_cpf_socio",
                    "qualificacao_socio",
                    "data_entrada_sociedade",
                    "pais",
                    "representante_legal",
                    "nome_representante",
                    "qualificacao_representante_legal",
                    "faixa_etaria",
                ],
            },
            "simples": {
                "colunas": [
                    "cnpj_basico",
                    "opcao_simples",
                    "data_opcao_simples",
                    "data_exclusao_simples",
                    "opcao_mei",
                    "data_opcao_mei",
                    "data_exclusao_mei",
                ],
            },
            "paises": {"colunas": ["codigo", "descricao"]},
            "municipios": {"colunas": ["codigo", "descricao"]},
            "qualificacoes": {"colunas": ["codigo", "descricao"]},
            "naturezas": {"colunas": ["codigo", "descricao"]},
            "cnaes": {"colunas": ["codigo", "descricao"]},
            "motivos": {"colunas": ["codigo", "descricao"]},
        }

    def identificar_tipo_arquivo(self, nome_arquivo: str) -> str:
        """Identifica o tipo de arquivo pelo nome"""
        nome_lower = nome_arquivo.lower()

        if "empre" in nome_lower:
            return "empresas"
        elif "estabe" in nome_lower or "estable" in nome_lower:
            return "estabelecimentos"
        elif "socio" in nome_lower:
            return "socios"
        elif "simples" in nome_lower:
            return "simples"
        elif "pais" in nome_lower:
            return "paises"
        elif "munic" in nome_lower:
            return "municipios"
        elif "quali" in nome_lower:
            return "qualificacoes"
        elif "natur" in nome_lower:
            return "naturezas"
        elif "cnae" in nome_lower:
            return "cnaes"
        elif "moti" in nome_lower:
            return "motivos"
        else:
            return "desconhecido"

    def agrupar_arquivos_por_tipo(self) -> Dict[str, List[Path]]:
        """Agrupa os ZIPs por tipo"""
        arquivos_por_tipo: Dict[str, List[Path]] = {}

        for arquivo in sorted(self.pasta_zip.glob("*.zip")):
            tipo = self.identificar_tipo_arquivo(arquivo.name)
            if tipo != "desconhecido":
                arquivos_por_tipo.setdefault(tipo, []).append(arquivo)

        return arquivos_por_tipo

    def processar_csv_para_parquet(self, tipo: str, arquivos: List[Path]):
        """
        Processa múltiplos ZIPs do mesmo tipo e gera um Parquet (um arquivo por tipo).
        Sem deduplicação.
        """
        logger.info(f"Processando {len(arquivos)} arquivo(s) do tipo: {tipo}")

        schema_info = self.schemas.get(tipo)
        if not schema_info:
            logger.warning(f"Schema não definido para tipo: {tipo}")
            return

        # Tudo texto: tipo inferido muda entre chunks e perde zeros à esquerda dos códigos
        schema = pa.schema([(coluna, pa.string()) for coluna in schema_info["colunas"]])
        arquivo_parquet = self.pasta_parquet / f"{tipo}.parquet"
        # Só substitui o Parquet anterior se todos os arquivos forem lidos sem erro
        arquivo_tmp = arquivo_parquet.with_suffix(".tmp")

        with pq.ParquetWriter(arquivo_tmp, schema, compression="snappy") as writer:
            for arquivo_zip in tqdm(arquivos, desc=f"Processando {tipo}"):
                for chunk in pd.read_csv(
                    arquivo_zip,
                    sep=";",
                    encoding="latin1",
                    header=None,
                    names=schema_info["colunas"],
                    dtype=str,
                    chunksize=100000,
                    low_memory=False,
                    na_values=["", "NULL", "null"],
                    on_bad_lines="skip",
                ):
                    writer.write_table(pa.Table.from_pandas(chunk, schema=schema, preserve_index=False))

        arquivo_tmp.replace(arquivo_parquet)
        logger.info(f"✓ Parquet criado: {arquivo_parquet}")

    def gerar_relatorio(self):
        """Gera relatório dos arquivos Parquet criados"""
        logger.info("\n" + "=" * 60)
        logger.info("RELATÓRIO DE ARQUIVOS PARQUET")
        logger.info("=" * 60)

        arquivos_parquet = list(self.pasta_parquet.glob("*.parquet"))
        if not arquivos_parquet:
            logger.warning("Nenhum arquivo Parquet foi gerado!")
            return

        for arquivo in arquivos_parquet:
            tamanho_mb = arquivo.stat().st_size / (1024 * 1024)

            try:
                parquet_file = pq.ParquetFile(arquivo)
                num_linhas = parquet_file.metadata.num_rows

                logger.info(f"\n{arquivo.name}")
                logger.info(f"   Tamanho: {tamanho_mb:.2f} MB")
                logger.info(f"   Registros: {num_linhas:,}")
            except Exception as e:
                logger.error(f"Erro ao ler metadados de {arquivo.name}: {e}")

    def executar_pipeline(self):
        """Executa o pipeline completo (sem deduplicação)"""
        logger.info("=" * 60)
        logger.info("INICIANDO PIPELINE DE DADOS CNPJ (SEM DEDUPLICAÇÃO)")
        logger.info("=" * 60)

        # Passo 1: Agrupar arquivos por tipo
        logger.info("\nAgrupando arquivos por tipo...")
        arquivos_por_tipo = self.agrupar_arquivos_por_tipo()

        if not arquivos_por_tipo:
            logger.error("Nenhum arquivo foi encontrado para processar!")
            return

        for tipo, arquivos in arquivos_por_tipo.items():
            logger.info(f"  - {tipo}: {len(arquivos)} arquivo(s)")

        # Passo 2: Processar cada tipo para Parquet
        logger.info("\nProcessando arquivos para Parquet...")
        for tipo, arquivos in arquivos_por_tipo.items():
            self.processar_csv_para_parquet(tipo, arquivos)

        # Passo 3: Relatório
        self.gerar_relatorio()

        logger.info("\n" + "=" * 60)
        logger.info("PIPELINE CONCLUÍDO COM SUCESSO!")
        logger.info("=" * 60)


# Script principal
if __name__ == "__main__":
    PASTA_ZIP = r"./dados_cnpj"            # Onde estão os ZIPs baixados
    PASTA_PARQUET = r"./data/cnpj_parquet" # Onde serão salvos os Parquets

    pipeline = CNPJDataPipeline(PASTA_ZIP, PASTA_PARQUET)
    pipeline.executar_pipeline()
