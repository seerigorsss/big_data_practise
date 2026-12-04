# Big Data: практика по Hadoop и Spark

Выполненные лабораторные работы раздела «Методы обработки больших данных» (практика) —
репозиторий курса [SergUSProject/BigDataProcSystems_practice](https://github.com/SergUSProject/BigDataProcSystems_practice)
(С. В. Усовик, МГТУ им. Н. Э. Баумана).

**Выполнил:** Игорь Сироткин, группа ИУ6-54Б.

Каждая практика курса оформлена отдельным Jupyter-ноутбуком: теория из методички в сжатом виде, команды и код,
реальные выводы выполнения, решения заданий `TODO` и выводы. Все ноутбуки выполнены целиком «сверху вниз»
(`jupyter nbconvert --execute`), результаты сохранены в ячейках.

## Структура репозитория

```
hadoop/                 11 ноутбуков: HDFS, YARN, MapReduce, Hadoop в Docker
hadoop/projects/        исходники приложений (Java/Maven, Scala/sbt, Python), Dockerfile'ы, compose/stack-файлы
spark/                  30 ноутбуков: Spark Core/SQL, Livy, Kafka, Streaming, MLlib, GraphFrames, Docker, Kubernetes
spark/projects/         приложения Spark (Java, Python), Structured Streaming, web-служба, Docker и K8s-манифесты
```

## Окружение

| Компонент | Версия | Примечание |
|---|---|---|
| ОС | Ubuntu 24.04 | псевдораспределённый режим на одной машине (2 CPU, 8 ГБ RAM) |
| Java | OpenJDK 11 | в курсе — Java 8; Hadoop 3.3 и Spark 3.5 работают на 11 |
| Hadoop | 3.3.6 | HDFS + YARN (Capacity Scheduler, очереди `mrapp.dev/prod`, `sparkapp`, `default`) + JobHistory |
| Spark | 3.5.10 (Scala 2.12) | на YARN (очередь `sparkapp`), `spark.yarn.archive` и журнал событий в HDFS, History Server |
| Python | 3.11 (venv) | numpy, pandas, scikit-learn, pyarrow, matplotlib, kafka-python, redis, sparkmagic |
| Kafka | 3.9.2 (Scala 2.12) | режим ZooKeeper, как в методичке |
| Livy | 0.9.0-incubating | сборка для Spark 3 / Scala 2.12, Sparkmagic 0.23 |
| Maven / sbt | 3.9 / 1.10 | сборка Java- и Scala-приложений |
| Docker / Compose | 29 / v5 | Swarm, локальный registry |
| GraphFrames | 0.8.4-spark3.5-s_2.12 | |
| SynapseML | 1.1.3 | вместо MMLSpark 0.18 |

Первая ячейка каждого ноутбука задаёт переменные окружения (`JAVA_HOME`, `HADOOP_HOME`, `SPARK_HOME`, …;
всё установлено в `~/BigData`) и при необходимости клонирует репозиторий курса с данными в `~/BigDataProcSystems_practice`.
Следующая ячейка запускает недостающие демоны Hadoop (`hdfs/yarn --daemon start`), поэтому ноутбуки можно
выполнять независимо друг от друга.

## Hadoop

| № | Ноутбук | Содержание |
|---|---|---|
| 1 | [01_hdfs_basics](hadoop/01_hdfs_basics.ipynb) | дистрибутив и конфигурация псевдораспределённого HDFS, запуск, Web UI, команды `hdfs dfs`, журнал изменений NameNode (edit log), Java-приложение `BasicHDFSApp` на HDFS Java API с модульными тестами |
| 2 | [02_yarn_basics](hadoop/02_yarn_basics.ipynb) | конфигурация YARN и MapReduce, Capacity Scheduler: иерархия очередей, размещение приложений по имени, отказ в недопустимом запросе ресурсов, `refreshQueues` (остановка и удаление очереди), журналы и Job History |
| 3 | [03_mapreduce_basics_java](hadoop/03_mapreduce_basics_java.ipynb) | WordCount на Java (Maven), модульные тесты MRUnit, запуск с локальными файлами и на YARN, приоритет параметров конфигурации |
| 4 | [04_mapreduce_scala](hadoop/04_mapreduce_scala.ipynb) | WordCount на Scala, fat-jar через sbt-assembly, запуск с локальными файлами и на YARN |
| 5 | [05_mapreduce_python](hadoop/05_mapreduce_python.ipynb) | Hadoop Streaming: mapper/reducer на Python, локальный запуск и запуск на YARN, сравнение времени Java и Python |
| 6 | [06_mapreduce_average_counters](hadoop/06_mapreduce_average_counters.ipynb) | средний рейтинг товаров по отзывам Amazon (1.4 ГБ): собственный `Writable`, комбайнер, пользовательские счётчики, тесты, запуск на YARN |
| 7 | [07_mapreduce_sorted_ratings](hadoop/07_mapreduce_sorted_ratings.ipynb) | сортировка рейтингов: составной ключ, `Partitioner`, `SortComparator`, `GroupingComparator`, несколько редьюсеров |
| 8 | [08_hadoop_docker_base_images](hadoop/08_hadoop_docker_base_images.ipynb) | Hadoop в Docker, части 1–2: базовые образы на Ubuntu, Debian (multi-stage, JRE) и Alpine, сравнение размеров; найдена и исправлена причина падения DataNode на Alpine (`TODO` методички) |
| 9 | [09_hadoop_docker_master_worker](hadoop/09_hadoop_docker_master_worker.ipynb) | часть 3: образы master и worker, ssh-ключи, пользовательская сеть Docker |
| 10 | [10_hadoop_docker_compose](hadoop/10_hadoop_docker_compose.ipynb) | часть 4: кластер master + 3 worker в Docker Compose, запуск MapReduce-приложения из практики 6 |
| 11 | [11_hadoop_docker_swarm](hadoop/11_hadoop_docker_swarm.ipynb) | части 5–6: Docker Swarm, overlay-сеть, локальный registry, сервисы и stack-файл |

## Spark

| № | Ноутбук | Содержание |
|---|---|---|
| 1 | [01_spark_on_yarn](spark/01_spark_on_yarn.ipynb) | Spark на YARN: `spark-defaults.conf`, архив jar'ов в HDFS, очередь `sparkapp`, History Server, `spark-submit`/`pyspark`, режимы client/cluster |
| 2 | [02_spark_rdd_basics](spark/02_spark_rdd_basics.ipynb) | PySpark RDD API: все основные преобразования и действия, операции над парами ключ-значение (`reduceByKey`, `combineByKey`, `join`, `cogroup`, `partitionBy`, …) |
| 3 | [03_spark_df_basics](spark/03_spark_df_basics.ipynb) | PySpark DataFrame API: создание DataFrame из коллекций (`toDF`, `createDataFrame`) и из файлов в HDFS (через RDD и `spark.read`), схемы, основные операции |
| 4 | [04_spark_reviews_interactive](spark/04_spark_reviews_interactive.ipynb) | обработка отзывов Amazon в Jupyter: средний рейтинг товаров, фильтрация с broadcast-переменной, импорт модулей в `mapPartitions` |
| 5 | [05_spark_reviews_standalone_apps](spark/05_spark_reviews_standalone_apps.ipynb) | самостоятельные приложения на Java (Maven) и Python: модульные тесты, `spark-submit` локально и на YARN (client/cluster), большой датасет |
| 6 | [06_spark_udf](spark/06_spark_udf.ipynb) | пять способов категоризации значений: функция над RDD, Python UDF, Java UDF, встроенные функции, Pandas UDF (`TODO` курса); сравнение производительности |
| 7 | [07_spark_df_biketrips](spark/07_spark_df_biketrips.ipynb) | поездки Citi Bike (~943 тыс.): станции на карте, пространственное соединение станций с зонами Нью-Йорка (GeoPandas, broadcast, `mapPartitions`), число поездок со станций и тепловые карты |
| 8 | [08_spark_livy_jupyter](spark/08_spark_livy_jupyter.ipynb) | Livy: пакетные задания и интерактивные сессии через REST, Sparkmagic в Jupyter |
| 9 | [09_kafka_basics](spark/09_kafka_basics.ipynb) | установка и настройка ZooKeeper и Kafka, создание topic, консольные producer/consumer и группы потребителей, клиенты на Python (`kafka-python`) |
| 10 | [10_spark_streaming_intro](spark/10_spark_streaming_intro.ipynb) | DStreams: преобразования без состояния, `updateStateByKey`, оконные преобразования |
| 11 | [11_spark_streaming_kafka](spark/11_spark_streaming_kafka.ipynb) | Kafka как источник: DStream на Scala (`spark-streaming-kafka-0-10`) и Structured Streaming на Python |
| 12 | [12_spark_streaming_kafka_tweets](spark/12_spark_streaming_kafka_tweets.ipynb) | producer «твитов» → Kafka → потоковый подсчёт слов и хэштегов, окна по времени события |
| 13 | [13_spark_streaming_spam_classifier](spark/13_spark_streaming_spam_classifier.ipynb) | sklearn-модель классификации спама в потоковом приложении |
| 14 | [14_spark_streaming_updatable_broadcast](spark/14_spark_streaming_updatable_broadcast.ipynb) | периодически обновляемая broadcast-переменная (переобучаемая модель) |
| 15 | [15_spark_streaming_web_service](spark/15_spark_streaming_web_service.ipynb) | web-служба Spring Boot → Kafka → Spark Streaming → Redis → web-страницы и REST API |
| 16 | [16_structured_streaming_output_modes](spark/16_structured_streaming_output_modes.ipynb) | Structured Streaming: режимы вывода `complete` и `update` |
| 17 | [17_structured_streaming_append_timestamp](spark/17_structured_streaming_append_timestamp.ipynb) | метка времени события в потоке, режим `append` |
| 18 | [18_structured_streaming_window_append](spark/18_structured_streaming_window_append.ipynb) | окна по времени события, watermark, режим `append` |
| 19 | [19_mllib_rdd_basics](spark/19_mllib_rdd_basics.ipynb) | MLlib (RDD API): линейная и полиномиальная регрессия, решающие деревья, логистическая регрессия, K-Means (решающее дерево для классификации — `TODO` курса) |
| 20 | [20_mllib_rdd_spam_classification](spark/20_mllib_rdd_spam_classification.ipynb) | классификация SMS-спама на RDD: `HashingTF`, наивный байесовский классификатор, ROC/PR AUC, матрица ошибок |
| 21 | [21_mllib_df_price_regression_cv](spark/21_mllib_df_price_regression_cv.ipynb) | Boston House Price: линейная регрессия, Pipeline, кросс-валидация и выбор модели; дополнительно — сравнение с GBT на всех признаках |
| 22 | [22_mllib_df_docclass](spark/22_mllib_df_docclass.ipynb) | многоклассовая классификация текстов 20 Newsgroups: токенизация, стоп-слова, TF-IDF, наивный Байес, биграммы в конвейере, Train-Validation Split и кросс-валидация |
| 23 | [23_mllib_df_movie_recommendation](spark/23_mllib_df_movie_recommendation.ipynb) | MovieLens: baseline, item-based коллаборативная фильтрация (модуль курса `itemrecom.py`), факторизация матрицы рейтингов ALS с кросс-валидацией, сравнение по RMSE |
| 24 | [24_mllib_df_purchase_tree](spark/24_mllib_df_purchase_tree.ipynb) | прогноз покупки: заполнение пропусков, one-hot кодирование, решающее дерево, случайный лес и градиентный бустинг с выбором модели |
| 25 | [25_spark_sklearn_models](spark/25_spark_sklearn_models.ipynb) | sklearn-модели в Spark: `mapPartitions` (`TODO` курса), Python/Pandas UDF, распределённый подбор гиперпараметров |
| 26 | [26_spark_synapseml_image_recognition](spark/26_spark_synapseml_image_recognition.ipynb) | распознавание изображений CIFAR-10: SynapseML `ImageFeaturizer` (ResNet-50, ONNX) + логистическая регрессия |
| 27 | [27_graphframes_airplanes](spark/27_graphframes_airplanes.ipynb) | GraphFrames: граф авиамаршрутов OpenFlights, степени вершин, PageRank, поиск мотивов, BFS, компоненты сильной связности |
| 28 | [28_spark_docker_yarn](spark/28_spark_docker_yarn.ipynb) | Spark на YARN в Docker: базовый образ, master с Jupyter, кластер в Docker Compose |
| 29 | [29_spark_k8s_standalone_deployments](spark/29_spark_k8s_standalone_deployments.ipynb) | Spark Standalone в Kubernetes: образ `docker-image-tool.sh`, Deployments и Services, масштабирование |
| 30 | [30_spark_k8s_spark_submit](spark/30_spark_k8s_spark_submit.ipynb) | Spark on Kubernetes через `spark-submit`: RBAC, сервисный аккаунт, параметры отправки |

## Адаптация к актуальным версиям

Методички курса написаны под Hadoop 3.1/3.2, Spark 2.4 и Python 2/3.6, поэтому часть примеров пришлось обновить
(в каждом ноутбуке отличия описаны в начале и рядом с изменённым кодом):

- **Spark 3 и Kafka в DStreams.** Python-модуль `pyspark.streaming.kafka` удалён в Spark 3. Алгоритмы практик 11–15
  с Kafka реализованы на Structured Streaming (`readStream.format("kafka")`, `foreachBatch`), а в практике 11 тот же
  DStream-алгоритм дополнительно выполнен на Scala (`spark-streaming-kafka-0-10`).
- **Twitter API.** Потоковые endpoint'ы Twitter API v1.1 закрыты, поэтому в практике 12 источник твитов заменён
  генератором сообщений в формате твита.
- **SynapseML.** `CNTKModel` и `ModelDownloader` из MMLSpark 0.18 удалены; распознавание CIFAR-10 выполнено через
  ONNX-модель ResNet-50 (`ImageFeaturizer`) и transfer learning.
- **Docker-образы.** `openjdk:8-*` удалены с Docker Hub → `eclipse-temurin`; обновлены версии Hadoop/Spark/py4j,
  устаревший атрибут `version` в compose-файлах, `docker-compose` v1 → `docker compose` v2.
- **Kubernetes.** В песочнице, где выполнялись ноутбуки, нельзя запустить узел Kubernetes (kubelet: `required cgroups
  disabled`, `minikube --vm-driver=none` требует systemd). Образы собраны по-настоящему, манифесты обновлены и
  проверены программно и через `kubectl --dry-run=client`, а работа Deployments воспроизведена на Docker тем же
  образом и теми же командами.
- **Сеть в контейнерах.** Исходящий HTTPS из контейнеров учебного стенда проходит через прокси с собственным
  сертификатом, поэтому в Dockerfile'ы добавлены аргументы `APT_MIRROR`, `APK_MIRROR`, `APACHE_MIRROR`/`HADOOP_URL`,
  `PIP_OPTS` (по умолчанию — стандартные источники), а дистрибутивы Apache и wheel-файлы раздаются с локального
  HTTP-зеркала.
- **Исправленные ошибки и `TODO` курса** (подробно — в ноутбуках): реализованы Pandas UDF, предсказания sklearn по
  партициям RDD, решающее дерево в MLlib; найдена причина падения DataNode в Alpine-образе (нативная `libhadoop.so`
  собрана под glibc → `SIGSEGV` на musl) — раздел «Рекомендации: TODO» методички; исправлены `master` в
  `WordCountReviewApp`, отправка в Kafka в producer'е твитов, разбор `created_at` новым парсером дат Spark 3,
  `footers`-кортеж и общий `HashingTF` для n-грамм в классификации документов, обучение `OneHotEncoder`, путь
  распаковки данных Citi Bike, `awk` в `start-spark.sh`, `spark.dynamicAllocation.maxExecutors=infinity` и путь
  к Java 8 в Docker-образе Spark, ресурсы NodeManager в Docker-кластере; для DStream-приёмника на YARN выделяется
  executor с двумя ядрами (иначе единственное ядро занято приёмником и микро-пакеты не обрабатываются) и др.

## Как запустить

1. Установить компоненты в `~/BigData` (`jdk11`, `hadoop`, `spark`, `kafka`, `livy`, `venv`) и сконфигурировать Hadoop
   и Spark, как описано в практиках Hadoop 1–2 и Spark 1.
2. Запустить `jupyter notebook` из корня репозитория и выполнять ноутбуки по порядку — каждый сам запускает нужные
   демоны и при необходимости скачивает данные.
