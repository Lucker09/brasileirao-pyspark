"""Pipeline do Brasileirão (2003-2024): leitura, limpeza, análise e gráfico."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("brasileirao").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# 1. Leitura
bruto = spark.read.csv("data/campeonato-brasileiro-full.csv", header=True, encoding="UTF-8")

# 2. Limpeza e tipagem
data = F.to_date("data", "dd/MM/yyyy")
# A edição de 2020 terminou em fevereiro de 2021
temporada = F.when((F.year(data) == 2021) & (F.month(data) <= 2), 2020).otherwise(F.year(data))
jogos = (bruto.select(
            F.col("ID").cast("int").alias("id"),
            temporada.alias("temporada"),
            F.trim("mandante").alias("mandante"),
            F.trim("visitante").alias("visitante"),
            F.col("mandante_Placar").cast("int").alias("gols_mandante"),
            F.col("visitante_Placar").cast("int").alias("gols_visitante"))
         .dropna().dropDuplicates(["id"]))
jogos.write.mode("overwrite").partitionBy("temporada").parquet("resultados/parquet")
jogos.createOrReplaceTempView("jogos")

# 3. Análises com Spark SQL
mando = spark.sql("""
    SELECT temporada,
           COUNT(*) AS partidas,
           ROUND(AVG(gols_mandante + gols_visitante), 2) AS media_gols,
           ROUND(100 * AVG(CAST(gols_mandante > gols_visitante AS INT)), 1) AS pct_mandante,
           ROUND(100 * AVG(CAST(gols_mandante = gols_visitante AS INT)), 1) AS pct_empate,
           ROUND(100 * AVG(CAST(gols_mandante < gols_visitante AS INT)), 1) AS pct_visitante
    FROM jogos GROUP BY temporada ORDER BY temporada
""")

# Uma linha por clube em cada partida
def lado(clube, pro, contra):
    return jogos.select(F.col(clube).alias("clube"), F.col(pro).alias("pro"), F.col(contra).alias("contra"))

clubes = (lado("mandante", "gols_mandante", "gols_visitante")
          .unionByName(lado("visitante", "gols_visitante", "gols_mandante"))
          .withColumn("pontos", F.when(F.col("pro") > F.col("contra"), 3)
                                 .when(F.col("pro") == F.col("contra"), 1).otherwise(0))
          .groupBy("clube")
          .agg(F.count("*").alias("jogos"), F.sum("pontos").alias("pontos"),
               F.sum(F.col("pro") - F.col("contra")).alias("saldo_gols"))
          .withColumn("aproveitamento", F.round(100 * F.col("pontos") / (3 * F.col("jogos")), 1))
          .orderBy(F.desc("aproveitamento")))

mando.show(30)
clubes.show(10)
mando.toPandas().to_csv("resultados/mando_de_campo.csv", index=False)
clubes.toPandas().to_csv("resultados/clubes.csv", index=False)

# 4. Gráfico
df = mando.toPandas()
plt.figure(figsize=(10, 5))
plt.plot(df.temporada, df.pct_mandante, marker="o", label="Vitória do mandante")
plt.plot(df.temporada, df.pct_visitante, marker="o", label="Vitória do visitante")
plt.plot(df.temporada, df.pct_empate, marker="o", label="Empate")
plt.title("Brasileirão: resultado por mando de campo")
plt.ylabel("% das partidas")
plt.legend()
plt.tight_layout()
plt.savefig("resultados/mando_de_campo.png", dpi=120)
spark.stop()
