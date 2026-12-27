# Etapa 3: pipeline automatizada

Cria as tabelas Gold e coordena todos os jobs com o AWS Step Functions, do tratamento dos dados ao aviso por e-mail.

## Fluxo

```mermaid
flowchart TD
    I([Início]) --> S
    subgraph S[Tratar Silver, em paralelo]
        S1[etl_vendas]
        S2[etl_estoques]
        S3[etl_redes_sociais]
    end
    S --> G
    subgraph G[Criar Gold, em paralelo]
        G1[gold_top_produtos_por_regiao]
        G2[gold_cobertura_de_estoque]
        G3[gold_avaliacao_e_vendas]
    end
    G --> OK[Avisar sucesso] --> F([Fim])
    S -. erro .-> E[Avisar falha]
    G -. erro .-> E
    E --> X([Pipeline com falha])
```

A definição está em [pipeline_zoop.asl.json](step_function/pipeline_zoop.asl.json).

## Tabelas Gold

| Tabela | Linhas | Conteúdo |
|---|---|---|
| `tb_top_10_produtos_por_regiao_gold` | 52 | Posição, unidades e receita dos mais vendidos em cada região, com os empates |
| `tb_cobertura_de_estoque_gold` | 30 | Saldo atual de cada produto e quantos meses ele dura |
| `tb_avaliacao_e_vendas_gold` | 30 | Nota média, percentual de notas negativas, unidades e receita de cada produto |

## O que mudei em relação ao curso

- **A falha aparece como falha:** no curso, quando um job quebra, o fluxo envia o e-mail e termina como bem-sucedido. Aqui, ele termina no estado `Fail`, então o histórico e os alarmes mostram o erro.
- **Jobs em paralelo:** as três bases não dependem uma da outra, então rodam ao mesmo tempo. A Gold só começa quando toda a Silver termina.
- **Qualidade antes de gravar:** cada job Gold confere o resultado e para antes de apagar a tabela anterior. Um resultado errado não substitui um certo.
- **Top 10 de cada região:** no curso, a tabela traz os 10 produtos mais vendidos no país, abertos por região. Assim, fica de fora o frigobar, terceiro mais vendido no Nordeste. Aqui, cada região tem seu próprio ranking.
- **Estoque restante:** o curso soma entradas menos vendas, sem as 100 unidades iniciais de cada produto. Aqui, uso o saldo real e o ritmo de vendas.

## Como rodar no computador

Precisa de Python e Java. Usa os mesmos dados da [etapa 1](../01-etl-glue) e roda tudo, da Bronze à Gold.

```bash
pip install -r requirements.txt
python rodar_local.py CAMINHO_DA_PASTA_BRONZE
```

O resultado fica em `saida/gold`. O script roda os jobs em sequência. Ele não executa a Step Function.

## Como rodar na AWS

1. Crie um job Spark no Glue para cada arquivo de `jobs/`, desta etapa e da etapa 1. O nome do job é o nome do arquivo sem `.py`.
2. Crie um tópico no SNS, inscreva seu e-mail e confirme a inscrição.
3. Crie a Step Function com o conteúdo de `pipeline_zoop.asl.json`, trocando `${Bucket}` e `${TopicoSNS}` pelos seus valores.
4. Dê à função da Step Function as permissões de [permissoes.json](step_function/permissoes.json), trocando região, conta e tópico.
5. Para automatizar, crie um agendamento no EventBridge Scheduler. O estoque é mensal, então uma vez por mês basta: `cron(0 6 1 * ? *)`.

Cada execução roda seis jobs do Glue, que são cobrados. Desative o agendamento e exclua os recursos ao terminar.
