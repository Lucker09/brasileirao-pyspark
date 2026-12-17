# Análise do Brasileirão com PySpark (2003–2024)

Pipeline em Python que lê os resultados do Campeonato Brasileiro, limpa e tipa os dados, grava em Parquet particionado por temporada e responde perguntas com Spark SQL.

## Perguntas e resultados
- **O mando de campo pesa?** Em todas as temporadas o mandante venceu mais que o visitante.
- **Essa vantagem mudou?** A média de vitórias do mandante caiu de 51,5% (2003–2007) para 45,8% (2020–2024).
- **E os gols?** A média por partida caiu de 2,85 para 2,40 nos mesmos períodos.
- **Quem teve melhor aproveitamento?** Palmeiras (54,0%), seguido de São Paulo (53,9%).

![Resultado por mando de campo](resultados/mando_de_campo.png)

## Como executar
Requer Python 3.10+ e Java 17 ou 21.

    pip install -r requirements.txt
    python pipeline.py

## Dados
[adaoduque/Brasileirao_Dataset](https://github.com/adaoduque/Brasileirao_Dataset). A edição de 2020, encerrada em 2021, é tratada como temporada 2020. O ranking considera os pontos obtidos em campo, sem punições, e clubes com diferentes números de partidas.
