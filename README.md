# Banco Cidade Inteligente — Pipeline de Detecção de Fraudes (Databricks DLT)

Pipeline de Engenharia de Dados construída em **Databricks Delta Live Tables (DLT)** utilizando a **Arquitetura Medallion** para processar transações financeiras (dataset **PaySim**) com foco em detecção de fraudes.

Os dados refinados são disponibilizados em quatro visões especializadas na camada **Gold**, modeladas sob medida para:
- **Machine Learning (LightGBM):** features otimizadas para modelos baseados em árvores.
- **Machine Learning (KNN):** features normalizadas e codificadas para algoritmos baseados em distância.
- **Business Intelligence (BI):** tabela fato pré-agregada para dashboards de alta performance.
- **Agentes de IA (LLMs / Text-to-SQL):** camada semântica em linguagem natural.

---

## Visão Geral da Arquitetura

```text
[Volume Unity Catalog (CSV PaySim)]
               │
               ▼
       ┌───────────────┐
       │ Camada Bronze │  -> Ingestão bruta em lote (Schema-on-Read + Auditoria)
       └───────┬───────┘
               │
               ▼
       ┌───────────────┐
       │ Camada Silver │  -> SSOT: Tipagem, DLT Expectations, Hash SHA-256 e Deduplicação
       └───────┬───────┘
               │
       ┌───────┴───────────────────┬──────────────────────┬───────────────────────┐
       ▼                           ▼                      ▼                       ▼
┌──────────────┐           ┌──────────────┐       ┌──────────────┐        ┌──────────────┐
│  Gold ML     │           │  Gold ML     │       │  Gold BI     │        │  Gold IA     │
│  (LightGBM)  │           │  (KNN)       │       │  (Fato)      │        │  (Semântica) │
└──────────────┘           └──────────────┘       └──────────────┘        └──────────────┘
```
## Resumo das Camadas e Tabelas

| Camada | Tabela de Destino | Propósito Principal |
| :--- | :--- | :--- |
| **Bronze** | `bronze.cidade_inteligente_transacoes` | Ingestão bruta em lote via Unity Catalog com *Schema-on-Read* (`STRING`) e metadados de auditoria. |
| **Silver** | `silver.transacoes` | Fonte única da verdade (SSOT) com validação via *DLT Expectations*, deduplicação, tradução e chave primária imutável. |
| **Gold ML (LGBM)** | `gold_ml.gbm_transacoes` | Features para árvores: preserva nulos, aplica *One-Hot Encoding* e histórico comportamental sem *data leakage*. |
| **Gold ML (KNN)** | `gold_ml.knn_transacoes` | Features para distância Euclidiana: normalização `[0,1]`, escala logarítmica e codificação cíclica temporal. |
| **Gold BI** | `gold_dashboard.bi_fato_transacoes` | Tabela fato pré-agregada com volumetria, fraudes, valor retido preventivamente e exposição líquida. |
| **Gold IA** | `gold_agente.ia_dados_transacoes` | Visão semântica otimizada para LLMs, traduzindo flags e códigos para linguagem natural. |

---

## Detalhamento Técnico

### 1. Camada Bronze (Ingestão)
- **Leitura Resiliente (*Schema-on-Read*):** Leitura em lote via *Materialized View* a partir de um Volume do Unity Catalog com `inferSchema => false`, forçando todas as 11 colunas originais como `STRING` para evitar quebras na ingestão.
- **Governança e Recuperação:** Inclusão de `_metadata.file_path` (`arquivo_origem`), timestamp `data_ingestao` e coluna `_rescued_data` para isolamento de linhas corrompidas.

### 2. Camada Silver (Refinamento e Qualidade)
- **Qualidade de Dados (*DLT Expectations*):** Tipagem segura com `TRY_CAST` e regras restritivas (`CONSTRAINT ... ON VIOLATION DROP ROW`) para descartar valores financeiros negativos, steps inválidos ou tipos nulos sem interromper a pipeline.
- **Chave Primária Determinística:** Geração de `id_transacao` via hash **SHA-256** (truncado em 16 caracteres) sobre 9 atributos estáticos protegidos com `COALESCE`, excluindo a flag de fraude para garantir estabilidade.
- **Deduplicação e Padronização:** Remoção de duplicatas com `QUALIFY ROW_NUMBER() = 1`, tradução de domínios para português sem acentuação (ex: `cash_in` → `deposito`) e desdobramento do campo `step` em `hora_do_dia`, `dia_simulacao` e `dia_semana`.

### 3. Camadas Gold (Consumo Especializado)

#### Machine Learning — LightGBM (`gold_ml.gbm_transacoes`)
- *One-Hot Encoding* manual para tipos de transação e blocos de turno (`madrugada`, `manha`, `tarde`, `noite`).
- Perfil do destinatário (cliente vs. comércio pelo prefixo `"M"`) e contagens históricas em janelas de 24h.
- **Prevenção de Data/Target Leakage:** Omissão de saldos pós-transação e uso estrito de `1 PRECEDING` nas funções de janela. Preserva valores contínuos e nulos nativamente.

#### Machine Learning — KNN (`gold_ml.knn_transacoes`)
- **Restrição de Domínio:** Filtra apenas operações de saque e transferência (onde ocorrem as fraudes no PaySim), aplicado *após* o cálculo do histórico global do recebedor.
- **Escalonamento Estrito `[0, 1]`:** Transformação logarítmica (`LN`) com divisores fixos corporativos (`3.0` e `18.5`) para evitar vazamento de métricas globais, e codificação cíclica da hora via **Seno e Cosseno**.
- **Limpeza Geométrica:** Remoção de registros com `NaN` e poda de variáveis ruidosas (como dia da semana) para mitigar a maldição da dimensionalidade.

#### Business Intelligence (`gold_dashboard.bi_fato_transacoes`)
- Pré-agregação por **Tipo de Operação**, **Perfil do Destinatário** e **Recorte Temporal** (Dia e Turno).
- Criação da coluna `ordem_turno` (1 a 4) para ordenação cronológica correta nos visuais.
- **Métricas de negócio:** Valor Retido (Bloqueio Preventivo) para regras estáticas (> $200k ou saldo inicial nulo) e Exposição Líquida (casos que exigem atuação do ML). Percentuais são omitidos propositalmente para preservar integridade matemática em filtros dinâmicos.

#### Agentes de IA / LLMs (`gold_agente.ia_dados_transacoes`)
- **Tradução Semântica:** Conversão de flags binárias e prefixos internos para termos legíveis (`eh_fraude` → `"sim"`/`"nao"`, prefixos `'M'`/`'C'` → `"comercio"`/`"cliente"`, `isFlaggedFraud` → `"possivel fraude"`/`"normal"`).
- **Otimização para Contexto e SQL:** Remoção de colunas técnicas desnecessárias para economizar tokens e padronização total em minúsculas sem acentos, reduzindo alucinações em filtros `WHERE` gerados por agentes *Text-to-SQL*.

---

## Tecnologias Utilizadas
- **Databricks Delta Live Tables (DLT)**
- **Unity Catalog**
- **Delta Lake**
- **SQL**
