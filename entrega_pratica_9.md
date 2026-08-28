# Entrega da Prática 9

## 1. Conclusão sobre as Abordagens
As três abordagens alcançaram exatamente o mesmo resultado: **São Paulo - R$ 928.42**.
Em termos de clareza, a abordagem utilizando **Spark SQL** demonstrou ser a mais legível e natural para responder a pergunta, pois utiliza a mesma sintaxe declarativa do SQL padrão, sendo facilmente compreendida por analistas de dados e exigindo menos conhecimento da API programática do Spark. A abordagem **DataFrame** também é bastante expressiva, limpa e altamente recomendada na API do PySpark, ao contrário da abordagem via **RDD**, que exigiu muito processamento manual (mapeamento de chaves-valor, `reduceByKey`, cálculos de média separados, etc) tornando o código consideravelmente mais verboso e suscetível a erros.

## 2. Cuidados de Memória Citados (OOM)
Para evitar problemas de falta de memória (OOM - Out of Memory) no processamento, tomamos as seguintes ações citadas:
1. **Reaproveitamento com `.cache()`**: Utilizamos a função `.cache()` no DataFrame de *join* entre pedidos e clientes para materializá-lo em memória. Isso foi crucial porque usamos o DataFrame para responder mais de uma pergunta (maior ticket médio e cidade com mais pedidos). O cache evita a reexecução completa de cálculos caros.
2. **Liberação com `.unpersist()`**: O cache continua ocupando memória nos Executores até ser liberado. Por esse motivo, ao final das operações utilizamos explicitamente o `.unpersist()` para descartar esses dados da memória e evitar o esgotamento dos recursos do cluster.
3. **Evitar o `.collect()`**: Como citado nas dicas de cuidados de memória, evitamos sempre puxar grandes volumes de dados de volta para o nó Driver usando `collect()`, usando operações nativas do Spark como `first()` no fim dos aggregations.
