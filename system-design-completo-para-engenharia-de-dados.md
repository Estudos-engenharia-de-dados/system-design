# System Design para Engenharia de Dados - Guia Completo

> Material de estudo baseado no curso [Introduction to Modern System Design](https://www.educative.io/courses/grokking-the-system-design-interview/introduction-to-modern-system-design?openHLOPage=true)
>Estude pelas referências ao final do documento.

> **Nota sobre nomenclatura:** este material usa um **framework de 6 passos:**
> 
> (Requisitos → Pipeline → Modelagem → Armazenamento → Qualidade/Observabilidade → Escalabilidade/Operações).

---

## Conhecimento técnico + Domínio de avaliação em system design de dados

A maior parte de nós engenheiros de dados **tem conhecimento técnico**, sabemos o que é Kafka, Spark, star schema.
O problema é que system design de dados é **aberto por natureza**: se você pedir a dez engenheiros seniores para
desenhar a mesma pipeline de ingestão, você recebe dez arquiteturas válidas diferentes, cada uma com trade-offs diferentes
(custo, latência, complexidade, tratamento de falha). 
Não existe "a" resposta certa, existe a resposta que você consegue **justificar** e sustentar quando o seu entrevitador ou o cenário
muda as restrições:

> E se o volume triplicar?, e se a origem virar não confiável?


Exemplos clássicos de entrevista SWE (encurtador de URL, feed do Twitter) ou testes técnicos testam um domínio diferente
do que interessa para engenharia de dados. Foca em: escalabilidade de serviços web, latência de requisição/resposta, cache,
balanceamento de carga, CAP em bancos transacionais, design de API. 
A pergunta típica é "como servir X milhões de usuários simultâneos com baixa latência".

Em engenharia de dados, os testes técnicos, avalia outra coisa: nossa capacidade de desenhar e justificar pipelines de dados
sob incerteza e trade-offs específicos do domínio de dados, não de sistemas transacionais.
Isso inclui, tipicamente:

- Ingestão e confiabilidade da origem - como lidar com fontes instáveis, schema drift, duplicação, exactly-once vs at-least-once.
- Modelagem de dados - star schema vs. snowflake, normalização vs. desnormalização, quando usar wide tables.
- Escolha batch vs. streaming - e principalmente quando cada um se justifica (não é "streaming é sempre melhor").
- Armazenamento e formato - particionamento de data lake, formatos colunares (Parquet, ORC), lifecycle de dados (hot/warm/cold).
- Qualidade e observabilidade de dados - como você detecta que um pipeline está entregando dado errado (não só que está fora do ar),
validação de schema, lineage, SLAs de frescor de dado.
- Escalabilidade e custo operacional - como o pipeline se comporta se o volume triplicar, e principalmente:
quanto isso custa (custo é um trade-off central em dados de um jeito que não é tão central em system design tradicional).

A diferença central é: em SWE tradicional, a pergunta é "o sistema aguenta a carga e responde rápido?".
Em dados, a pergunta é "o dado que chega do outro lado está certo, completo e a tempo - e você consegue provar isso quando alguém perguntar?"

---

## O framework de 6 passos

Independente da pergunta específica - construir um lakehouse de e-commerce, uma pipeline de recomendação, um sistema de detecção de fraude - a mesma estrutura de seis etapas se aplica:

1. **Levantamento de requisitos** - entender o problema antes de desenhar qualquer caixa.
2. **Design de pipeline** - como os dados se movem da origem ao destino (batch vs. streaming, arquitetura).
3. **Modelagem de dados** - o formato das tabelas: medallion, star schema, SCDs.
4. **Armazenamento e formatos de arquivo** - onde e como os dados residem fisicamente.
5. **Qualidade de dados e observabilidade** - como saber que a saída da pipeline está correta.
6. **Escalabilidade, backfills e DataOps** - como o sistema se comporta sob carga e sob falha.

Costumamos usar a abordagem **"amplo e depois afunilar"**: começam com uma pergunta ampla 
("desenhe uma pipeline que rastreia atividade de usuário") e depois aprofundam em dois ou três dos seis tópicos.

---

## Passo 1 - Levantamento de Requisitos

Este é o passo mais **subestimado**. A maioria de nós, ansiosa, já começa desenhando Kafka e Spark no quadro.
Isso é um erro: os primeiros cinco minutos devem ser gastos **fazendo perguntas**, não desenhando.

### Requisitos funcionais (o quê o sistema precisa fazer)

Três perguntas centrais:

1. **Quem é o usuário final?** Um analista de marketing rodando SQL? Um time de ML alimentando um feature store?
Um time de produto monitorando métricas em tempo real? A resposta aqui já direciona toda a arquitetura - um analista
de marketing normalmente aceita batch; um time de ML servindo recomendações em tempo real exige streaming.
2. **O que exatamente eles precisam?** Métricas agregadas, eventos brutos, ou snapshots históricos?
4. **Como vão acessar os dados?** SQL direto, uma ferramenta de BI (Tableau, Power BI), ou uma API REST?

**Exemplo prático**: um time de marketing quer entender o funil de compra (home → busca → visualização de produto → carrinho → compra),
segmentado por tipo de usuário e tipo de dispositivo, atualizado diariamente e consumido via Tableau.
Isso já define um requisito funcional claro: métricas de funil, granularidade diária, segmentadas, acessadas via BI.

### Requisitos não funcionais (como o sistema deve se comportar)

Quatro áreas centrais:

- **SLA de latência**: os dados precisam estar frescos em menos de um minuto (→ streaming) ou uma hora é aceitável (→ batch)? Essa única resposta pode redefinir todo o design.
- **Volume**: gigabytes, terabytes ou petabytes por dia? Isso determina se uma ferramenta single-node (Pandas, Polars) resolve ou se é necessário compute distribuído (Spark).
- **Disponibilidade**: quanto de downtime o sistema tolera?
- **Retenção de dados**: os dados ficam para sempre ou são movidos para uma camada de arquivo depois de X dias?

A mesma pergunta vaga ("desenhe uma pipeline de atividade de usuário") leva a **duas arquiteturas completamente diferentes**:
se o consumidor é o time de marketing com SLA de 1 hora, é uma pipeline batch clássica (Spark + Airflow + Delta).
Se o consumidor é um time de ML alimentando recomendações em tempo real (estilo Uber Eats mostrando restaurantes em alta agora),
é uma arquitetura de streaming (Kafka + Flink/Spark Structured Streaming + feature store online).

### Estimativa de capacidade 

Fazer essa conta em **voz alta, junto com o seu entrevistador**, sinaliza que você pensa em números, não só em teoria.
Exemplo de raciocínio:

- 5 milhões de usuários ativos diários, 2 sessões por usuário, 30 eventos por sessão → **300 milhões de eventos/dia**.
- Cada evento é um JSON de ~700 bytes → **~210 GB/dia**, ou **~6,3 TB/mês**.
- Esse volume já descarta ferramentas single-node (Pandas/Polars) e justifica Spark.
- Retendo 12 meses na camada bronze: ~75 TB antes de compressão; com Parquet/Delta (compressão de 2–5x), cai para **15–38 TB**
perfeitamente gerenciável em S3.
- Como o SLA é de atualização horária, **não há necessidade de infraestrutura de streaming** - um job Spark agendado via Airflow já resolve.

O valor dessa conta não é a precisão, é mostrar que você raciocina em ordens de grandeza e que **os números guiam decisões concretas
de ferramenta, formato de storage e orquestração**, não o contrário.

---

## Passo 2 - Design de Pipeline

A primeira decisão é sempre: **batch ou streaming**?

### Batch

Responsável pela maioria absoluta das pipelines em produção. Faz sentido quando o custo pesa mais que a latência.
Stack típica: Spark para o processamento pesado, Airflow/Prefect/Dagster para orquestração. 
Padrão: fonte → extração → pouso em object storage (S3/ADLS) → camadas bronze/silver/gold → serving (dashboard).

**Exemplo**: uma DAG do Airflow dispara às 2h da manhã, extrai dados do Postgres, um job Spark limpa e
move para a camada silver, outro agrega por produto/região na camada gold, e às 6h o dashboard do Tableau já está atualizado.

### Streaming

Necessário quando a latência é o requisito dominante - dashboards em tempo real, detecção de fraude,
sistemas orientados a eventos, qualquer SLA abaixo de um minuto. Stack típica: Kafka para ingestão e buffer,
Spark Structured Streaming ou Flink para processamento, Delta Lake para a camada histórica e um banco de baixa latência 
(Redis, DynamoDB, Cassandra) como camada de serving.

**Exemplo**: em um app de transporte, quando uma corrida termina, o evento vai para o Kafka; o Spark Structured Streaming consome,
enriquece com metadados do motorista, calcula o total acumulado, e escreve o resultado no Redis,
de onde o app do motorista lê instantaneamente.

### Arquitetura Lambda

Quando o sistema precisa **tanto** de dados históricos batch **quanto** de dados em tempo real, a arquitetura Lambda
roda dois caminhos paralelos que convergem numa camada de serving comum:

- **Camada de velocidade (speed layer)**: processa eventos em tempo real (ex.: Flink lendo do Kafka em milissegundos),
escrevendo resultados imediatos (tarifa, ETA do motorista) num cache como Elasticache.
- **Camada batch**: os mesmos eventos também são gravados (via algo como o AWS Data Firehose) em S3, e jobs noturnos (via EMR/Spark)
calculam métricas agregadas que dependem de contexto histórico (ex.: quais zonas têm maior demanda às sextas entre 18h–21h).
- A camada de serving **combina os dois sinais**: o tempo real informa "o que está acontecendo agora" (dados ruidosos, sem contexto histórico), o batch informa a linha de base histórica (preciso, mas desatualizado). Juntos, dão uma estimativa mais confiável - por exemplo, uma estimativa de tarifa dinâmica combinando a demanda atual em uma região com a média histórica daquele horário/dia da semana.

Um ponto interessante: as duas camadas são **desacopladas** - se a camada de streaming (Flink) cair para um deploy, a camada batch
continua escrevendo no S3 sem interrupção, porque nenhuma depende da outra para funcionar.

### Arquitetura Kappa

A resposta à complexidade operacional da Lambda: **por que manter duas bases de código fazendo praticamente a mesma coisa?**
Na Kappa, existe apenas **um caminho de streaming**; para reprocessar dados históricos, você simplesmente reproduz (replay)
os eventos armazenados no Kafka através da mesma pipeline.
Isso funciona porque o Kafka pode reter dados por dias, semanas ou meses - ele deixa de ser um buffer temporário
e passa a atuar como **armazenamento histórico**.

Fluxo prático de reprocessamento: você cria um novo grupo de consumidores no Kafka, aponta esse grupo para um offset no passado
(ex.: "duas semanas atrás"), deixa a pipeline reprocessar esses eventos com a lógica nova até alcançar o presente, e então troca
a saída antiga pela nova.

**Limitação real**: reprocessar meses de histórico via um stream processor (feito para lotes pequenos e contínuos) é tecnicamente possível,
mas muito mais lento do que um job Spark lendo tudo em paralelo. Por isso, a maioria das empresas hoje não usa Kappa "pura" - 
elas gravam os dados tanto no Kafka quanto em S3/ADLS para processamento histórico, o que na prática é a **abordagem lakehouse**.

---

## Passo 3 - Modelagem de Dados

Numa sua entrevista, não basta desenhar tabelas fato/dimensão - o entrevistador vai **questionar** suas escolhas: por que não desnormalizar?
O que acontece quando essa dimensão muda? Como isso performa em escala?

### Arquitetura Medallion (Bronze, Silver, Gold)

- **Bronze**: dados brutos, exatamente como chegaram da origem (dumps JSON, logs de CDC), sem transformação nem validação.
Filosofia: se algo der errado depois, você sempre pode voltar e reprocessar a partir daqui.
- **Silver**: dados limpos e estruturados - parsing de JSON, enforcement de schema, deduplicação, casting de tipos.
É aqui que residem as tabelas fato e dimensão - a fonte confiável para analistas e engenheiros.
- **Gold**: conjuntos de dados pré-agregados e pré-unidos, prontos para consulta direta por analistas -
consultas rápidas, sem joins complexos.

**Exemplo (Spotify)**: bronze recebe o evento bruto de "música tocada" (usuário, música, duração, dispositivo); silver constrói `fact_streams`
e `dim_songs`; gold agrega em algo como "streams diários por artista".

### Star Schema vs. One Big Table (OBT)

- **Star schema** (normalizado): fatos e dimensões separados em tabelas distintas (`fact_orders`, `dim_customers`, `dim_products`).
Ferramentas de BI são otimizadas para esse padrão; é mais fácil de manter e os joins, quando bem indexados, performam bem.
- **One Big Table (OBT, desnormalizado)**: tudo pré-unido numa única tabela larga.
Elimina a complexidade de join para o usuário final e é ideal quando existe um padrão de consulta bem conhecido e repetitivo
(ex.: um dashboard consultado por 20 pessoas todo dia, sempre com o mesmo filtro).

**O trade-off real**: se um atributo de dimensão muda (ex.: categoria de produto de "roupas" para "vestuário"), 
no star schema você atualiza **uma linha** na tabela de dimensão. Na OBT, esse valor está duplicado em potencialmente 
milhões de linhas de pedidos - atualizar isso em escala, multiplicado por várias dimensões que podem mudar, 
vira um pesadelo de manutenção. A escolha precisa ser justificada pelo padrão de uso real, não por preferência.

### Slowly Changing Dimensions (SCD)

Cenário: um usuário faz upgrade de plano gratuito para premium. Você sobrescreve o registro ou preserva o histórico?

- **Tipo 1 (sobrescrever)**: simples, mas perde histórico - você não consegue mais responder "quantos usuários estavam no plano
gratuito há 6 meses".
- **Tipo 2 (preservar histórico)**: a linha antiga recebe uma data de validade (`valid_to`) e é "fechada"; uma nova linha
é inserida com o novo valor e `valid_to = null` (indicando que é o registro ativo). Isso permite consultar o estado histórico
de qualquer dimensão em qualquer ponto no tempo - o padrão recomendado sempre que o histórico importa (ex.: tier do cliente,
plano de assinatura, geografia do usuário ao longo do tempo).

### Particionamento, bucketing e liquid clustering

O padrão mais comum e quase sempre correto é **particionar por data de evento**, já que a maioria das consultas de série 
temporal filtra por data. Se uma parcela grande das consultas também filtra por uma coluna de alta cardinalidade (ex.: país/região),
essa pode virar uma **chave de partição secundária**.

O problema do particionamento tradicional é a **rigidez**: se você particiona por data mas o padrão de consulta muda para filtrar
por região, a estratégia perde eficácia - e mudar exige reescrever toda a tabela. O **liquid clustering** (disponível no Databricks)
resolve isso reorganizando os dados dinamicamente com base nas colunas de interesse, sem exigir reescrita completa quando o padrão de
consulta evolui.

---

## Passo 4 - Armazenamento e Formatos de Arquivo

Esse tópico parece "chato" à primeira vista, mas o impacto de performance é enorme: numa tabela com 200 colunas e um bilhão de linhas,
se a consulta só precisa de três colunas, um formato de linha (CSV) obriga o motor a ler tudo;
um formato colunar (Parquet) lê só as três colunas necessárias e ignora as outras 197 - a diferença entre escanear a 
tabela inteira e escanear menos de 2% dela.

### Parquet (colunar)

Formato padrão para cargas analíticas. Como os dados são armazenados coluna por coluna, uma consulta que filtra por poucas
colunas se beneficia de **column pruning** (pula colunas irrelevantes) e, como o Parquet guarda estatísticas por arquivo, 
o motor também pode pular arquivos inteiros que não podem satisfazer o filtro. Excelente para cargas **read-heavy**.

### Avro (orientado a linha)

Melhor para cargas **write-heavy** - típico de sistemas de streaming, onde cada evento precisa ser serializado e escrito
como um registro completo, um após o outro, o mais rápido possível. Reorganizar dados por coluna (como o Parquet exige) 
tem overhead de tempo e memória que é aceitável em um job batch horário, mas inviável quando 10 mil eventos por segundo 
estão chegando via Kafka.

### Por que Delta Lake / Iceberg / Hudi importam

Simplesmente despejar arquivos Parquet crus em S3 tem três problemas sérios:

1. **Sem garantias ACID**: dois jobs Spark escrevendo na mesma tabela ao mesmo tempo podem sobrescrever dados um do outro silenciosamente
sem erro visível.
2. **Sem enforcement de schema**: alguém escreve uma string numa coluna que deveria ser inteiro, e isso só é descoberto quando
um pipeline downstream quebra.
3. **Problema dos arquivos pequenos**: pipelines de streaming gerando milhares de arquivos Parquet minúsculos geram overhead
de I/O (abrir/fechar cada arquivo) que deixa consultas mais lentas.

Formatos de tabela como **Delta Lake**, **Iceberg** e **Hudi** resolvem isso com transações ACID, múltiplos escritores sem corrupção, **time travel** (consultar a tabela como ela estava ontem ou há um mês), evolução de schema sem quebrar pipelines existentes, e comandos de compactação que mesclam arquivos pequenos em arquivos maiores e mais eficientes.

### Banco relacional vs. não relacional

- **Relacional**: escolha quando os dados são estruturados, com relacionamentos claros entre entidades, exigem forte consistência
(compliance ACID) e consultas complexas.
- **Não relacional**: escolha quando você precisa de flexibilidade de estrutura, lida com dados semiestruturados/não estruturados ou
que evoluem rapidamente, e pode trocar consistência estrita por velocidade e disponibilidade - típico de logs, dados de redes sociais,
dados de IoT.

---

## Passo 5 - Qualidade de Dados e Observabilidade

Tudo que foi coberto até aqui assume que os dados fluindo pela pipeline estão corretos - uma suposição perigosa.
Origens mudam sem aviso, campos ficam nulos, contagens de linhas caem - e sem verificações de qualidade,
o pipeline roda "com sucesso", escreve dados ruins nas tabelas, e stakeholders tomam decisões erradas antes que alguém perceba.

### As 5 dimensões de qualidade de dados

1. **Completude**: todos os dados esperados estão presentes? (ex.: tabela que normalmente recebe 10 milhões de linhas/dia hoje só tem 7,5 milhões - algo upstream quebrou.)
2. **Acurácia**: os dados fazem sentido? (ex.: um valor de pedido negativo, ou um horário de entrega anterior ao horário do pedido - coisas que a origem pode permitir, mas a lógica de qualidade da pipeline nunca deveria aceitar.)
3. **Consistência**: os mesmos dados concordam entre sistemas diferentes? (ex.: a tabela de pedidos diz que a receita de março foi X, mas a tabela de pagamentos diz Y - algo está quebrado.)
4. **Frescor**: os dados estão atualizados dentro do SLA esperado? (ex.: o dashboard deveria atualizar diariamente, mas a última atualização foi há três dias.)
5. **Unicidade**: existem duplicatas? (ex.: uma pipeline que tenta de novo após um timeout e acaba escrevendo o mesmo lote duas vezes, inflando todas as métricas.)

Cada verificação de qualidade que você propõe numa entrevista deve se encaixar explicitamente em uma dessas cinco dimensões -
isso demonstra que você tem uma estrutura, não está só "adicionando checks" de forma vaga.

### Contratos de dados (shift-left quality)

Verificações tradicionais capturam problemas **depois** que o dado já entrou no sistema.
Um **contrato de dados** é um acordo formal entre produtor e consumidor de dados que define antecipadamente o schema,
os tipos, quais campos são obrigatórios e quais valores são aceitos - e qualquer mudança de schema exige versionamento e aviso prévio.
Se o contrato é quebrado, isso é sinalizado **antes** mesmo de o dado entrar na camada bronze. 
Na prática, isso é implementado via schema registries (ex.: Avro com Confluent Schema Registry) e ferramentas de validação 
como **Great Expectations**.
A ideia central é **deslocar a qualidade para a origem**: em vez de capturar dados ruins dentro da pipeline, você previne o problema na origem.

### Observabilidade em nível de pipeline

Além da qualidade dos dados em si, é preciso monitorar a **saúde da pipeline**: o DAG está rodando? Falhou? Está demorando 3 horas
quando deveria levar 40 minutos (sinal de que o volume de dados aumentou ou o cluster está subdimensionado)?
Isso é monitorado via métricas nativas de ferramentas de orquestração (Airflow, Prefect, Dagster) ou plataformas dedicadas como Datadog
ou CloudWatch.

---

## Passo 6 - Escalabilidade, Backfills e DataOps

### Idempotência: a regra de ouro

Se você rodar a mesma pipeline duas vezes com a mesma entrada, o resultado deve ser **idêntico** - sem duplicatas, sem dados faltando,
rodando uma vez ou cinco vezes. Isso parece óbvio, mas exige design intencional. A técnica prática mais comum é usar `MERGE` em vez
de `INSERT` para cargas incrementais: um `MERGE` atualiza um registro existente ou insere um novo (rodar duas vezes dá o mesmo resultado),
enquanto um `INSERT` simplesmente acumula linhas a cada execução.

### Estratégias de backfill

Backfill é reprocessar dados históricos já processados anteriormente - algo comum na rotina de qualquer time de dados. 
Dois cenários típicos:

1. **Correção de bug**: a pipeline calculava duração de entrega errado por meses; depois de corrigir o código, é preciso reprocessar o histórico afetado com a lógica correta.
2. **Mudança de regra de negócio**: a definição de "pedido total" muda (agora exclui cancelamentos em 24h) e os relatórios antigos, calculados com a definição antiga, precisam ser recalculados.

Se a tabela usa Delta Lake ou Iceberg, é possível **sobrescrever diretamente as partições afetadas** com segurança, porque esses formatos
suportam transações atômicas: ou a escrita da partição inteira acontece com sucesso, ou nada muda - 
os consumidores downstream nunca veem dados parciais, mesmo se o job falhar no meio do caminho.

### Evolução de schema: flexível no bronze, rígido no silver/gold

Origens de dados eventualmente vão mudar - uma coluna nova aparece, um campo é renomeado, um tipo muda de inteiro para string.
Nenhuma dessas mudanças é dramática isoladamente, mas qualquer uma delas pode quebrar jobs Spark ou corromper dashboards se o 
pipeline não estiver preparada.

A abordagem recomendada: **seja flexível na camada bronze, rígido nas camadas silver e gold**. Na bronze, aceite tudo como vier - 
sem validar, sem rejeitar; se uma coluna nova aparece, ela simplesmente é adicionada (o Delta Lake suporta isso com a opção `mergeSchema`).
A bronze é a rede de segurança - você quer capturar cada informação bruta, mesmo que o formato mude. 
Já silver e gold impõem um schema estrito, porque analistas, dashboards e pipelines de ML dependem de previsibilidade
(ex.: "o valor do pedido sempre é decimal"). Uma coluna nova pousa automaticamente na bronze, mas só chega à silver quando o código
da pipeline explicitamente a mapeia, valida e decide onde ela pertence.

---

## Estudo de caso completo: pipeline de analytics em tempo real para delivery de comida (estilo Uber Eats / DoorDash)

**Pergunta**: desenhe uma pipeline de analytics em tempo real para uma plataforma de delivery de comida, que precisa rastrear
eventos de pedido e métricas de entrega, servindo tanto **dashboards operacionais em tempo real** para parceiros restaurantes 
quanto **relatórios de negócio agregados diários** para o time executivo.

### 1. Requisitos

Perguntas de esclarecimento antes de desenhar qualquer coisa:

- **Quem são os usuários finais?** Parceiros restaurantes (querem pedidos ativos, ganhos do dia) e o time executivo (relatórios de negócio).
- **SLAs de latência?** Dashboard do restaurante: ≤ 2 minutos ponta a ponta. Dashboard executivo: 1 dia é aceitável.
- **Volume aproximado?** 5 milhões de pedidos/dia; no horário de pico (jantar, 19h–21h), ~500 mil pedidos/hora.
- **Quais eventos são rastreados?** Seis tipos, em ordem cronológica: pedido feito, restaurante confirmou, motorista designado, motorista retirou, motorista entregou, ou pedido cancelado.
- **Retenção de dados?** 2 anos para analytics, 90 dias para serving em tempo real.

### 2. Estimativa de capacidade

- 5 milhões de pedidos × 6 eventos = **30 milhões de eventos/dia**.
- Em segundos: ~350 eventos/s em média; no pico (500 mil pedidos/hora × 6 eventos ÷ 3.600s) ≈ **833 eventos/s**.
- Esse volume é **facilmente gerenciável** por um cluster Kafka modesto (3 brokers), com 6–12 partições dando paralelismo suficiente para consumidores Spark Structured Streaming.
- Cada evento ~1 KB → 30 GB/dia; com retenção de 2 anos, ~22 TB antes de compressão, caindo para **4–11 TB** com compressão Parquet/Delta - perfeitamente gerenciável em S3/ADLS.
- Camada de serving em tempo real (ex.: Redis): 50 mil restaurantes ativos × ~1 KB de métricas cada = apenas **~50 MB** - cabe facilmente na memória de uma única instância Redis.

Conclusão da estimativa: a escala do problema é **moderada, não massiva** - isso já orienta a simplicidade do design.

### 3. Arquitetura: uma plataforma, dois padrões de consumo

Não se trata de construir dois sistemas separados, mas **uma única plataforma de dados** (a fonte de verdade é o stream de eventos no Kafka)
com **duas visões derivadas**, cada uma otimizada para seu consumidor e SLA - uma arquitetura no estilo **Lambda**:

- **Caminho A (streaming)**: eventos de pedido chegam ao Kafka, particionados por ID do restaurante. Spark Structured Streaming consome,
calcula métricas em tempo real (pedidos ativos, tempo médio de entrega na última hora) e escreve num banco NoSQL (ex.: Redis/DynamoDB),
que alimenta o dashboard ao vivo do restaurante.
- **Caminho B (batch)**: os mesmos eventos são sincronizados do Kafka para S3/ADLS como Parquet bruto (via algo como AWS Data Firehose,
se em ambiente AWS). Uma pipeline medallion completa (bronze → silver → gold) processa isso, e a camada gold alimenta o dashboard diário
do time executivo.

### 4. Modelo de dados (medallion)

- **Bronze**: eventos de pedido crus em JSON, exatamente como chegaram do Kafka - fonte de verdade imutável.
- **Silver**: tabelas fato e dimensão - `fact_orders` (ID do pedido, restaurante, motorista, timestamps de cada etapa, valor total, duração da entrega), `dim_restaurants`, `dim_drivers`.
- **Gold**: tabelas agregadas - métricas diárias por restaurante (para o relatório executivo) e a tabela que serve o dashboard ao vivo (derivada do caminho de streaming).

### 5. Verificações de qualidade de dados por camada

- **No registro de schema / contrato de dados**: valida a estrutura antes mesmo de entrar na bronze.
- **Bronze**: `event_type` deve estar dentro de um conjunto de valores válidos; a combinação (ID do pedido + tipo de evento) não deve ser duplicada (se acontecer, registra o problema em vez de descartar o dado silenciosamente).
- **Silver**: checagens de nulo em atributos críticos; **integridade referencial** (todo `restaurant_id` na tabela de fatos deve existir na dimensão de restaurantes - pedidos "órfãos" indicam um restaurante nunca cadastrado); regras de negócio (ex.: duração de entrega entre 1 e 180 minutos); consistência temporal (retirada deve ser depois do pedido feito; entrega deve ser depois da retirada); checagens de volume (comparar a contagem de linhas do dia com a média móvel dos últimos 7 dias).
- **Gold**: checagens de agregação - taxa de cancelamento entre 0% e 100%, tempo médio de entrega positivo e dentro de um intervalo logicamente aceitável.

### 6. Escalabilidade e operações

- **Estratégia de backfill**: como reprocessar de forma segura um intervalo de datas se a lógica de agregação mudar.
- **Idempotência**: a pipeline deve produzir o mesmo resultado rodando N vezes com a mesma entrada - requisito não negociável.
- **Evolução de schema**: bronze usa schema-on-read (aceita tudo); silver e gold impõem schema estrito, com `mergeSchema` habilitado para acomodar novas colunas de forma controlada.

---

## Um conselho para sua entrevista

Candidatos que falham geralmente **têm** conhecimento técnico de Kafka, Spark, Delta - mas pulam direto para as ferramentas
sem entender o problema, gastam pouco tempo no levantamento de requisitos, e desenham só para o "caminho feliz" sem considerar falhas.

Candidatos que passam **desaceleram**: investem tempo real fazendo perguntas ao entrevistador, tornam seu raciocínio visível
(explicam em voz alta por que escolheram uma tecnologia/caminho em vez de outro, com prós e contras), e tratam a entrevista como
uma conversa de design colaborativa, não um teste de memorização de ferramentas.

---

## Checklist rápido de revisão

| Passo | Perguntas-chave para praticar |
|---|---|
| 1. Requisitos | Quem usa? O que precisam? Como acessam? Qual SLA de latência, volume, disponibilidade, retenção? |
| 2. Pipeline | Batch ou streaming? Lambda ou Kappa? Por quê? |
| 3. Modelagem | Medallion, star schema ou OBT? Qual SCD? Qual estratégia de particionamento? |
| 4. Armazenamento | Parquet ou Avro? Por que um formato de tabela aberto (Delta/Iceberg)? Relacional ou não relacional? |
| 5. Qualidade | Quais das 5 dimensões cada verificação cobre? Onde entram contratos de dados? |
| 6. Operações | O pipeline é idempotente? Como você faz backfill? Como trata evolução de schema? |

## Dever de casa - Roteiro de prática sugerido

1. Escolha um sistema (rede social, app de transporte, processador de pagamentos) e passe pelos 6 passos em voz alta, cronometrando ~45 minutos, sem consultar nada - veja onde trava.
2. Sempre comece pelo levantamento de requisitos e pela estimativa de capacidade **antes** de nomear qualquer ferramenta - deixe os números guiarem as escolhas.
3. Para cada escolha de arquitetura, pratique dizer em voz alta o trade-off que você está aceitando e como mitigaria o risco - essa é a diferença que os entrevistadores mais valorizam.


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






