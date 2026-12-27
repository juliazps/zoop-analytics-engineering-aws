# Etapa 4: dashboard

Página interativa com vendas, estoque e avaliações da Zoop, feita com os dados das etapas [1](../01-etl-glue) e [3](../03-pipeline-automatizada).

**[Abrir o dashboard](https://juliazps.github.io/zoop-analytics-engineering-aws/04-dashboard/)**

![Dashboard com vendas por região e produto, estoque e avaliações](dashboard.png)

## O que ele mostra

- **Vendas:** total, por região e os produtos mais vendidos na região escolhida no filtro.
- **Estoque:** os 10 produtos com menor saldo, com entradas, vendas e quantos meses o estoque dura.
- **Avaliações:** vendas por nota e a comparação entre as notas 5 e 4.

## O que mudei em relação ao curso

A organização dos painéis segue o dashboard do curso, feito no Amazon QuickSight. Esta versão é uma página em HTML e JavaScript, para ficar pública, sem login e sem custo.

Também corrigi os números:

- **Vendas:** o dashboard do curso mostra 35.760 unidades na soma dos 10 produtos mais vendidos. O valor certo é 7.152, exatamente cinco vezes menos. Isso indica que os jobs rodaram cinco vezes e acrescentaram os dados a cada execução. Neste projeto, cada job limpa o destino antes de gravar. O total daqui, 20.078, inclui todos os produtos.
- **Estoque:** o do curso mostra 122 fornos elétricos restantes. São 222, porque faltou somar as 100 unidades iniciais.
- **Comparativo de estoque:** o do curso empilha restante, entradas e vendidas, mas essa soma não tem significado. Aqui, as barras ficam lado a lado.
- **Avaliações:** a pizza mostra que há mais notas altas, não que nota alta aumenta as vendas. Por isso, incluí a correlação entre a nota e as vendas de cada produto, que é praticamente zero.

## Como gerar de novo

Rode antes o `rodar_local.py` da [etapa 1](../01-etl-glue) e o da [etapa 3](../03-pipeline-automatizada). Depois, nesta pasta:

```bash
pip install -r requirements.txt
python gerar_dashboard.py
```

O script coloca os dados em `modelo.html` e cria o `index.html`. Para mudar o visual, edite o `modelo.html`.
