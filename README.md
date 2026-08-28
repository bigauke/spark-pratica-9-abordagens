# Prática 9 - Abordagens Spark e Otimização

Neste repositório, está contida a resolução da Prática 9 (Cost/Benefit: RDD vs DataFrame vs SQL), onde exploramos três diferentes abordagens na API do Spark para calcular qual cidade tem o maior ticket médio:
1. Usando a API de RDD.
2. Usando a API de DataFrame.
3. Usando a API do Spark SQL.

Além disso, abordamos cuidados especiais com o uso de memória:
- A importância de aplicar **cache** em dados que serão reusados em diferentes ações (ex: achar a cidade com mais pedidos usando o mesmo dataset recém-calculado).
- Como liberar espaço do executor explicitamente chamando o `unpersist()`.
- Prevenção de Out Of Memory (OOM) no nó Driver evitando a coleta prematura dos dados com comandos como `collect()`, usando operações nativas ou ações limitadas (como `first()`).

## Como rodar
O projeto está containerizado em Docker. Para rodar:

```bash
docker compose up --build
```

O resultado vai ser gravado em um arquivo local, ou você pode visualizar os logs no console da aplicação.
