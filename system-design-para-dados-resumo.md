# System Design para Dados - resumo

## 0. Antes de tudo: regra de negócio

Até aqui, os fundamentos que vimos (pipeline, batch × streaming, Medallion, OLTP × OLAP,etc)
são **peças de lego**.
A gente já sabe o que cada peça faz. O que falta agora é saber **quem decide qual peça usar**
e a resposta nunca é "a ferramenta que eu quero treinar". É a **regra de negócio**.

### O que é regra de negócio

Regra de negócio é a necessidade real de quem vai usar o dado, dita em termos de 
**o que precisa acontecer**, não em termos técnicos.

Compare:

- ❌ "Preciso de um pipeline com Kafka e Spark Streaming."
- ✅ "O gerente comercial precisa ver as vendas do dia até as 9h da manhã,
porque é quando ele decide o que vai promover na loja naquele dia."

A segunda frase não menciona nenhuma tecnologia. E é exatamente por isso que ela é mais valiosa:
**é a partir dela que a arquitetura inteira vai ser desenhada.** 
A primeira frase já é uma solução, e a gente  nem sabe ainda se o problema pede aquela solução.

### O que a regra de negócio define

Toda regra de negócio, quando bem escrita, carrega dentro dela as respostas para os seis requisitos técnicos que vamos ver a seguir:

> "O gerente precisa ver as vendas do dia até as 9h da manhã."

Dessa única frase já dá pra extrair:

- **Latência aceitável:** não precisa ser em tempo real (segundos), precisa estar pronto até um horário específico. Isso já elimina a necessidade de streaming caro.
- **Consistência:** é para tomada de decisão gerencial, não para uma transação financeira, provavelmente tolera pequenas imprecisões, mas não pode faltar dado.
- **SLA:** o prazo é literal: 9h da manhã. Se atrasar, o gerente toma decisão sem dado.
- **Volume/Velocidade:** dependem de quantas lojas, quantas vendas por dia, mas a pergunta certa já foi feita.

Ou seja: **a regra de negócio não é uma frase de introdução do projeto. Ela é o documento técnico mais importante que existe**,
porque toda decisão de arquitetura decorre dela.

### O erro mais comum de quem está aprendendo 

Quando alguém quer treinar uma ferramenta nova, o caminho natural costuma ser:

> "Vou montar um projeto usando Kafka." → desenha a arquitetura → procura um dataset que sirva → constrói o pipeline.

O problema é que isso inverte a ordem certa. Na prática, isso significa **nunca ter escrito uma regra de negócio de verdade**
o projeto nasce da ferramenta, não da necessidade. E isso tem um custo real: você aprende a *sintaxe* do Kafka,
mas não aprende a *decidir* se Kafka era mesmo a ferramenta certa para aquele problema. É treino de dedo, não treino de raciocínio.

A ordem correta é:

> Regra de negócio → requisitos técnicos (volume, velocidade, latência, consistência, orçamento, SLA) → arquitetura → só então, ferramentas.

### Mini-exercício: transformando uma frase vaga em regra de negócio

Pegue uma frase solta, do tipo que aparece em qualquer briefing malfeito:

> "Quero um dashboard atualizado."

Essa frase é inútil para desenhar qualquer coisa, "atualizado" pode significar 2 segundos ou 2 dias. Antes de tocar em qualquer ferramenta,
a gente precisa **fazer perguntas até virar uma regra de negócio de verdade**:

- Quem vai olhar esse dashboard? (um analista? um diretor? um sistema automatizado?)
- Com que frequência essa pessoa olha? (a cada minuto? uma vez por dia, de manhã?)
- O que ela decide com base nisso? (pausar uma campanha de marketing? aprovar um pagamento?)
- Qual o custo de estar atrasado ou errado? (perde-se dinheiro em minutos, ou é só um relatório informativo?)

Depois dessas perguntas, "quero um dashboard atualizado" pode virar:

> "O time de marketing precisa ver o desempenho das campanhas com no máximo 30 minutos de atraso,
para poder pausar anúncios que estão gastando mal durante o dia."

Agora sim isso é uma regra de negócio, e só a partir dela a gente começa a decidir latência, volume, ferramentas.

**Essa é a entrada de tudo o que vem a seguir.**
As seções abaixo mostram como transformar essa regra de negócio em decisões técnicas concretas.

---

## O erro mais comum

Quando alguém pergunta "como você desenharia uma arquitetura para X?", a resposta errada começa em ferramenta:

> "Eu usaria Spark com Kafka e Delta Lake."

A resposta certa começa em **requisito**:

> "Antes de desenhar, preciso entender: qual o volume, qual a latência aceitável, que tipo de consistência é necessária,
qual o orçamento e qual o SLA prometido ao negócio."

Ferramenta é conclusão. Requisito é ponto de partida. Esse é o núcleo de tudo que vem a seguir.

---

## 1. A espinha dorsal: os 6 requisitos que definem tudo

Todo exercício de System Design para Dados,seja entrevista, seja projeto real, deveria começar respondendo estas seis perguntas:

| Requisito | Pergunta que você faz | Exemplo de impacto |
|---|---|---|
| **Volume** | Quantos dados por dia/hora/segundo? | 500 GB/dia é diferente de 500 TB/dia |
| **Velocidade** | Os dados chegam em lote ou contínuos? | Define batch vs streaming |
| **Latência aceitável** | "Tempo real" significa 1 segundo ou 15 minutos? | Kafka+Flink vs Airflow+Spark batch |
| **Consistência** | Pode haver dado duplicado/atrasado? Precisa ser exato? | Idempotência, exactly-once vs at-least-once |
| **Orçamento** | Quanto a empresa quer gastar? | Serverless (Athena/Glue) vs cluster dedicado (Databricks) |
| **SLA** | Qual a promessa feita ao negócio? (disponibilidade, atraso máximo) | Define redundância, monitoramento, alertas |

**Por que isso importa:** as mesmas palavras ("tempo real", "big data", "dashboard atualizado") significam coisas completamente diferentes dependendo do contexto. "Tempo real" para um dashboard financeiro pode ser 500ms. Para um relatório gerencial, pode ser 10 minutos. A arquitetura que resolve um caso é um desperdício de dinheiro (ou insuficiente) para o outro.

Um sênior faz essas perguntas **antes** de desenhar. Um júnior já chega desenhando.

---

## 2. Do requisito à decisão: como isso se traduz em arquitetura

Depois de levantar os requisitos, a gente distribui as decisões em sete frentes.
Repare que cada uma delas é uma resposta a uma combinação dos requisitos acima,não uma escolha isolada de "ferramenta da moda".

### 2.1 Ingestão - como os dados chegam
- Batch (janelas fixas, ex: a cada hora)
- Streaming (evento a evento)
- CDC (Change Data Capture, captura mudanças em bancos transacionais)
- APIs / arquivos

*Decidido principalmente por:* velocidade + latência aceitável.

### 2.2 Armazenamento - onde os dados ficam
- Data Lake (S3, ADLS) - dados brutos, flexíveis, baratos
- Data Warehouse (Redshift, BigQuery, Snowflake) - dados estruturados, consultas rápidas
- Lakehouse (Delta Lake, Iceberg) - meio-termo: flexibilidade de lake + garantias de warehouse
- Banco relacional / NoSQL - para servir aplicações, não análises

*Decidido principalmente por:* volume + orçamento + tipo de consulta (analítica vs transacional).

### 2.3 Modelagem - como organizar os dados
- Medallion (Bronze/Silver/Gold)
- Star Schema / Snowflake Schema
- Data Vault
- Normalização vs desnormalização

*Decidido principalmente por:* quem consome (analistas de BI? cientistas de dados? outras aplicações?) e frequência de mudança de schema.

### 2.4 Processamento - como transformar
- Spark (batch pesado, grandes volumes)
- Flink (streaming de baixa latência)
- dbt (transformação declarativa em SQL, dentro do warehouse)
- Glue (serverless, menor operação)

*Decidido principalmente por:* velocidade + latência aceitável + orçamento (operar um cluster Spark tem custo de gente, não só de máquina).

### 2.5 Orquestração e observabilidade - como garantir que funciona
Esse é o eixo que **frequentemente fica de fora** de explicações introdutórias:
- Como você sabe que um pipeline falhou? (alertas, monitoramento)
- Como reprocessa sem duplicar dado? (idempotência)
- Como lida com schema drift (uma coluna nova aparece do nada)?
- Como faz backfill de um período específico sem reprocessar tudo?
- Ferramentas: Airflow, Dagster, Step Functions

*Decidido principalmente por:* SLA + consistência.

### 2.6 Performance e escala - como crescer sem quebrar
- Particionamento (ex: por data, porque a maioria das queries filtra por período)
- Clustering / Z-ordering
- Índices
- Cache
- Compressão e formato colunar (Parquet)

*Decidido principalmente por:* volume + padrão de consulta.

### 2.7 Governança e custo - como manter sustentável
- Catálogo de dados (Glue Data Catalog, Unity Catalog)
- Linhagem (lineage) - de onde veio esse dado?
- Qualidade de dados (testes, validações)
- Segurança (IAM, criptografia, mascaramento de dados sensíveis)
- **Custo como decisão contínua**, não só inicial: monitorar quanto cada pipeline custa, evitar reprocessamento desnecessário,
escolher entre serverless (paga por uso) e cluster dedicado (paga fixo, mas pode ser mais barato em alto volume)

*Decidido principalmente por:* orçamento + compliance da empresa.

---

## 3. Exemplo de pergunta de entrevista, resolvido com o framework

> "Temos 5 TB de arquivos CSV chegando diariamente. Precisamos disponibilizar dashboards em menos de 15 minutos."

**Passo 1 - Levantar requisitos (não pule isso):**
- Volume: 5 TB/dia é alto, mas não absurdo - não precisa necessariamente de streaming.
- Velocidade: chegada em arquivos → sugere batch, não eventos contínuos.
- Latência aceitável: 15 minutos é **generoso** para batch, mas **apertado** demais para um job Spark gigante rodando do zero.
- Consistência: dashboards de negócio geralmente toleram "quase exato", então at-least-once pode ser aceitável se houver deduplicação.
- Orçamento: não informado - pergunte. Isso muda tudo entre Glue serverless e um cluster Databricks fixo.
- SLA: "menos de 15 minutos" é o SLA em si - isso define se você precisa de processamento incremental (só o que chegou) em vez de reprocessar os 5 TB inteiros toda vez.

**Passo 2 - Decisões, já justificadas pelos requisitos:**
- Batch incremental (não streaming) - porque a fonte é arquivo, não evento.
- Processamento incremental, não full reprocess - porque 15 minutos não dá tempo de reler tudo.
- Formato de destino Parquet particionado por data - porque acelera a leitura para os dashboards.
- Orquestração com monitoramento de atraso - porque o SLA de 15 min precisa de alerta se estourar.
- Deduplicação/idempotência no processamento - porque arquivos CSV batem risco de reenvio duplicado.

Note que a resposta não é "eu uso Spark". É uma cadeia de decisões, cada uma amarrada a um requisito específico. 

---

## 4. Caminho de estudo sugerido

1. **Fundamentos**
   SQL · OLTP × OLAP · Modelagem de dados · ETL × ELT

2. **A espinha dorsal de requisitos** *(a parte que estava faltando)*
   Volume · Velocidade · Latência aceitável · Consistência · Orçamento · SLA

3. **Ferramentas**
   Spark · Airflow · Kafka · S3 · Glue · Databricks

4. **System Design para Dados** (a síntese das três anteriores)
   - Levantar requisitos antes de desenhar
   - Escolher tecnologias com base nesses requisitos, não no contrário
   - Entender trade-offs (custo, desempenho, consistência, manutenção)
   - Projetar pipelines completos, incluindo orquestração e observabilidade
   - Justificar cada decisão arquitetural em termos de negócio, não de tecnologia

---

## O que separa júnior de pleno/sênior, na prática

- **Júnior:** sabe usar Spark, Kafka, Airflow.
- **Pleno:** sabe quando usar cada um.
- **Sênior:** sabe perguntar os requisitos certos **antes** de decidir, e sabe dizer "não sei ainda, preciso entender melhor o SLA" em vez de já sair desenhando.

A diferença não está no vocabulário técnico. Está em começar pela pergunta certa.


## Referências
1.[Designing Data-Intensive Applications](https://www.amazon.com.br/Projetando-Aplica%C3%A7%C3%B5es-com-Intensivo-Dados/dp/6583913062/ref=sr_1_1?__mk_pt_BR=%C3%85M%C3%85%C5%BD%C3%95%C3%91&crid=JR3VP83QKD53&dib=eyJ2IjoiMSJ9.ZIZxiBPdH82r7dMq_d1MW_qOsHlvDVCKHtK2wdtoFDIisXIbdQhQKX0PHRmNls_zDDBcBHJqwd5MMkJGvVkg3VvIRF6YgWCui7Mppq2yEIz1pfQez8JpCzyAvHEq68wfUWtE6L6kM8t_l1KZWlimnEoMdocMISjcm_99whXvrP-bhnPoI8AXIbap2xujzrIH-cnHoB5Uy5dmo3Mt8Ezkl7wIejvEy5tKAUDweC6kgq0.O7veh7DQw_bSglmKSaqzVUP40hHTlEEHATw1gkY0lfY&dib_tag=se&keywords=Martin+Kleppmann&qid=1788340140&s=books&sprefix=martin+kleppmann%2Cstripbooks%2C202&sr=1-1&ufe=app_do%3Aamzn1.fos.45d70dca-64c9-4dda-a33f-ade433aacd08) -
Martin Kleppmann
O livro mais citado da área. Não é sobre ferramentas específicas, é sobre os princípios por trás delas: 
replicação, particionamento, consistência, transações distribuídas, processamento batch vs. streaming. 
Depois de ler esse livro, Kafka, Spark e bancos distribuídos deixam de parecer 
"caixas mágicas" - você entende o porquê de cada decisão de design. É denso, mas é a referência mais 
recomendada por listas de 2026.

2.[Azure- Designe de arquitetura overview](https://learn.microsoft.com/pt-br/azure/architecture/guide/?wt.mc_id=studentamb_625645)

3.[Introduction to Modern System Design](https://www.educative.io/courses/grokking-the-system-design-interview/introduction-to-modern-system-design?openHLOPage=true)

4.[Fundamentos de engenharia de dados - Joe Reis](https://www.amazon.com.br/Fundamentos-Engenharia-Dados-Construa-Sistemas/dp/8575228765/ref=sr_1_2?__mk_pt_BR=%C3%85M%C3%85%C5%BD%C3%95%C3%91&crid=ETWOU7N0MI74&dib=eyJ2IjoiMSJ9.986JInI3Y9NxxTaCKR0r2vqm90mwW3896W2AxAUmpGI.qmoFO9gDZAmgJhfDhs_PBJne9c1oQ5h-w5_fkuqjuq0&dib_tag=se&keywords=Fundamentos+de+engenharia+de+dados+-+Joe+Reis&qid=1788436192&s=books&sprefix=fundamentos+de+engenharia+de+dados+-+joe+reis%2Cstripbooks%2C203&sr=1-2&ufe=app_do%3Aamzn1.fos.45d70dca-64c9-4dda-a33f-ade433aacd08)

<div align="center">

<img width="100" height="100" alt="Image" src="https://github.com/user-attachments/assets/d5519dd7-15d3-4a08-86e3-775a9d3d7059" />

**Se gostou, deixa uma ⭐**

</div>
