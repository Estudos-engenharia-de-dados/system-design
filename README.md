# System Design para Engenharia de Dados 

Um guia de estudos em português, criado para ajudar engenheiros de dados,
especialmente quem está começando - a entender **como pensar**, não só **quais ferramentas usar**, 
na hora de desenhar sistemas de dados.

## Por que esse repositório existe

A maior parte do conteúdo disponível sobre engenharia de dados ensina ferramentas isoladas: 
"como usar o Kafka", "como usar o Spark", "como usar o Airflow". Isso é útil, mas resolve só metade do problema.

A outra metade - e é justamente a que mais separa quem está começando de quem já tem experiência - é saber **quando** 
usar cada ferramenta, e principalmente **por quê**. É muito comum encontrar alguém que sabe a sintaxe de cinco tecnologias diferentes, mas trava na hora de responder uma pergunta simples: *"para esse problema específico, qual dessas eu deveria usar, e por quê?"*

Esse repositório nasceu justamente para preencher essa lacuna. Ele parte de um princípio simples, repetido em praticamente 
todo material aqui dentro:

> **Regra de negócio → requisitos técnicos → arquitetura → só então, ferramentas.**

Ou seja: antes de perguntar "Kafka ou Kinesis?", a pergunta certa é "os dados precisam chegar em segundos ou uma 
hora de atraso é aceitável, e por quê?". A ferramenta é sempre a última decisão, não a primeira.

## Por que isso importa especialmente para quem está começando

Se você está entrando agora em engenharia de dados, é muito fácil cair numa armadilha comum: aprender uma ferramenta nova montando um projeto "porque sim" - "vou treinar Kafka" - e só depois procurar um problema (ou um dataset) que justifique usá-la. Isso ensina sintaxe, mas não ensina **raciocínio**. E raciocínio é exatamente o que é cobrado em entrevistas de system design e no dia a dia de quem já trabalha na área.

Este repositório tenta inverter esse hábito desde o início, trazendo:

- Os **fundamentos técnicos** de cada camada de um sistema de dados (ingestão, armazenamento, processamento, orquestração, modelagem) - explicados com o porquê de cada decisão, não só o "como fazer".
- Uma **filosofia de trabalho** que começa sempre pela necessidade real do negócio, antes de qualquer tecnologia.
- **Frameworks de entrevista** comparados lado a lado, para você entender que diferentes nomes (RADIO, 6-passos, etc.) costumam representar a mesma lógica.
- **Estudos de caso completos**, do requisito até a arquitetura final, incluindo estimativas de capacidade feitas do zero.
- Uma tabela clara do que separa **júnior, pleno e sênior** na prática - não é vocabulário técnico, é a forma de pensar.

## O que tem aqui

| Documento | Para quem é | Conteúdo |
|---|---|---|
| 📄 **Resumo** | Quem quer revisar rápido ou já tem alguma base | Uma visão condensada dos conceitos centrais - bom para consulta rápida antes de uma entrevista ou para relembrar um tópico específico |
| 📘 **Guia completo** | Quem quer estudar do zero ou se aprofundar de verdade | O material completo, unindo fundamentos técnicos + framework de requisitos + estudos de caso resolvidos passo a passo, do requisito à arquitetura |

A recomendação é: se você está começando, vá direto pro resumo e deepois para o **guia completo** - ele foi pensado para ser lido de ponta a ponta, camada por camada. O **resumo** vira uma ótima ferramenta de revisão.

## Contribuições são bem-vindas 🙌

Esse material é vivo e a área muda rápido. Se você:

- encontrou algo desatualizado ou impreciso;
- quer sugerir um exemplo, um caso de estudo ou uma ferramenta que ficou de fora;
- tem uma explicação melhor para algum conceito;
- quer traduzir, expandir ou reorganizar algum trecho;

fique à vontade para abrir uma *issue* ou mandar um *pull request*. O objetivo é que esse repositório cresça com a comunidade, especialmente pensando em quem está começando agora e teria se beneficiado de ter esse material mais cedo.

---

<div align="center">
<img width="100" height="100" alt="Image" src="https://github.com/user-attachments/assets/d5519dd7-15d3-4a08-86e3-775a9d3d7059" />

**Se gostou, deixa uma ⭐**
</div>
