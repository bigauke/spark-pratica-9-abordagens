import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

spark = SparkSession.builder.appName("Pratica9").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

dir_dados = os.path.join(os.path.dirname(__file__), "common", "dados")

print("="*60)
print("1. ABORDAGEM RDD")
print("="*60)
# Lendo arquivos textuais
rdd_pedidos = spark.sparkContext.textFile(os.path.join(dir_dados, "pedidos_grande.csv"))
header_pedidos = rdd_pedidos.first()
rdd_pedidos = rdd_pedidos.filter(lambda linha: linha != header_pedidos)

rdd_clientes = spark.sparkContext.textFile(os.path.join(dir_dados, "clientes.csv"))
header_clientes = rdd_clientes.first()
rdd_clientes = rdd_clientes.filter(lambda linha: linha != header_clientes)

# Mapeando: pedidos -> (cliente_id, valor_total)
rdd_pedidos_kv = rdd_pedidos.map(lambda x: x.split(",")).filter(lambda x: len(x) == 4 and x[2] != "").map(lambda x: (x[2], float(x[3])))

# Mapeando: clientes -> (cliente_id, cidade)
rdd_clientes_kv = rdd_clientes.map(lambda x: x.split(",")).filter(lambda x: len(x) == 4).map(lambda x: (x[0], x[2]))

# Join: (cliente_id, (valor_total, cidade))
rdd_join = rdd_pedidos_kv.join(rdd_clientes_kv)

# Reduzindo para média por cidade: map para (cidade, (valor, 1)), soma/contagem, média
rdd_cidade_valor = rdd_join.map(lambda x: (x[1][1], (x[1][0], 1)))
rdd_soma = rdd_cidade_valor.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
rdd_media = rdd_soma.mapValues(lambda v: v[0] / v[1])

resultado_rdd = rdd_media.sortBy(lambda x: x[1], ascending=False).first()
print(f"Maior ticket médio (RDD): {resultado_rdd[0]} - R$ {resultado_rdd[1]:.2f}\n")


print("="*60)
print("2. ABORDAGEM DATAFRAME (COM CACHE E REUSO)")
print("="*60)
df_pedidos = spark.read.csv(os.path.join(dir_dados, "pedidos_grande.csv"), header=True, inferSchema=True)
# Renomeando a coluna 'valor' para 'valor_total' conforme exigido no trecho de código do PDF
df_pedidos = df_pedidos.withColumnRenamed("valor", "valor_total")
df_clientes = spark.read.csv(os.path.join(dir_dados, "clientes.csv"), header=True, inferSchema=True)

# Aplicação de cache no join para reuso posterior
df_join_df = df_pedidos.join(df_clientes, on="cliente_id")
df_join_df.cache() # CUIDADO DE MEMÓRIA: Cacheando o dataframe pois ele será usado múltiplas vezes

# Utilizando o código exato do Passo 2 do roteiro
resultado_df = df_join_df.groupBy("cidade").avg("valor_total").orderBy("avg(valor_total)", ascending=False).first()
print(f"Maior ticket médio (DataFrame): {resultado_df['cidade']} - R$ {resultado_df['avg(valor_total)']:.2f}")

# Reutilizando o cache para outra pergunta
cidade_mais_pedidos = df_join_df.groupBy("cidade").count().orderBy(F.desc("count")).first()
print(f"Bônus: Cidade com mais pedidos (Reuso do Cache): {cidade_mais_pedidos['cidade']} - {cidade_mais_pedidos['count']} pedidos\n")


print("="*60)
print("3. ABORDAGEM SPARK SQL")
print("="*60)
df_pedidos.createOrReplaceTempView("pedidos")
df_clientes.createOrReplaceTempView("clientes")

resultado_sql = spark.sql("""
    SELECT clientes.cidade, AVG(pedidos.valor_total) as ticket_medio
    FROM pedidos
    JOIN clientes ON pedidos.cliente_id = clientes.cliente_id
    GROUP BY clientes.cidade
    ORDER BY ticket_medio DESC
    LIMIT 1
""").first()
print(f"Maior ticket médio (Spark SQL): {resultado_sql['cidade']} - R$ {resultado_sql['ticket_medio']:.2f}\n")


# CUIDADO DE MEMÓRIA: Liberar o cache quando não for mais necessário
df_join_df.unpersist()
print(">> CUIDADO DE MEMÓRIA: Cache liberado com unpersist().")
