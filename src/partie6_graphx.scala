// Partie 6 : le meme graphe avec GraphX (Scala, RDD).
//
// Lit les sommets et aretes exportes par src/partie6_graphframes.py, convertit les
// identifiants texte en VertexId (Long) uniques, puis calcule degres,
// composantes connexes et PageRank. Compare enfin les degres avec GraphFrames sur
// le meme sous-ensemble (Tanger) et sur le graphe complet.
//
// Usage (apres partie6_graphframes.py) :
//   docker compose exec jupyter spark-shell --name FastFood-Partie6-GraphX -i src/partie6_graphx.scala

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object Partie6GraphX {
  val Base = "s3a://lake/gold/graph_analysis"
  val SubsetCity = "Tanger"
  val Runs = 3

  /** Mediane de plusieurs executions, apres une execution d'echauffement. */
  def median(label: String)(block: => Unit): (String, Double) = {
    block
    val timings = (1 to Runs).map { _ =>
      val start = System.nanoTime()
      block
      (System.nanoTime() - start) / 1e9
    }.sorted
    val value = timings(Runs / 2)
    println(f"[temps] $label%-34s $value%.2f s (mediane de $Runs)")
    (label, value)
  }

  /** Une seule execution, pour les algorithmes iteratifs plus longs. */
  def once[T](label: String)(block: => T): (T, (String, Double)) = {
    val start = System.nanoTime()
    val result = block
    val seconds = (System.nanoTime() - start) / 1e9
    println(f"[temps] $label%-34s $seconds%.2f s")
    (result, (label, seconds))
  }

  def title(text: String): Unit = println(s"\n=== $text ===")

  def run(spark: SparkSession): Unit = {
    import spark.implicits._
    spark.sparkContext.setLogLevel("ERROR")

    title("1. Lecture et identifiants numeriques")
    val vertices = spark.read.parquet(s"$Base/vertices").cache()
    val edges = spark.read.parquet(s"$Base/edges").cache()
    // zipWithIndex donne a chaque identifiant texte un Long unique (0, 1, 2...).
    // Un hachage du texte serait plus simple, mais deux identifiants pourraient tomber
    // sur le meme Long : on ne prend pas ce risque.
    val ids = vertices.select("id").distinct().rdd.map(_.getString(0)).zipWithIndex().toDF("id", "vid").cache()
    println(s"Sommets : ${vertices.count()}  identifiants numeriques distincts : ${ids.select("vid").distinct().count()}")

    val vertexRdd: RDD[(VertexId, (String, String, String))] =
      vertices.join(ids, "id").select("vid", "id", "type", "city").rdd
        .map(r => (r.getLong(0), (r.getString(1), r.getString(2), r.getString(3))))

    def edgeRdd(frame: DataFrame): RDD[Edge[String]] =
      frame.join(ids.withColumnRenamed("id", "src").withColumnRenamed("vid", "srcId"), "src")
        .join(ids.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dstId"), "dst")
        .select("srcId", "dstId", "relationship").rdd
        .map(r => Edge(r.getLong(0), r.getLong(1), r.getString(2)))

    val graph = Graph(vertexRdd, edgeRdd(edges)).cache()
    println(s"Graphe GraphX : ${graph.vertices.count()} sommets, ${graph.edges.count()} aretes")

    title("2. Degres")
    val degreeDf = graph.degrees.toDF("vid", "degree")
      .join(graph.inDegrees.toDF("vid", "inDegree"), Seq("vid"), "left")
      .join(graph.outDegrees.toDF("vid", "outDegree"), Seq("vid"), "left")
      .na.fill(0, Seq("inDegree", "outDegree"))
      .join(ids, "vid")
      .join(vertices.select("id", "type", "label", "city"), "id")
      .cache()
    degreeDf.groupBy("type")
      .agg(count("*").as("sommets"), round(avg("degree"), 2).as("degre_moyen"), max("degree").as("degre_max"))
      .orderBy("type").show()
    println("Restaurants et livreurs associes au plus de commandes (degre entrant) :")
    degreeDf.filter($"type".isin("restaurant", "courier"))
      .select("type", "label", "city", "inDegree").orderBy(desc("inDegree"), asc("label")).show(6, false)
    degreeDf.select("id", "degree", "inDegree", "outDegree").write.mode("overwrite").parquet(s"$Base/graphx_degres")

    title("3. Composantes connexes")
    val (components, ccTime) = once("connectedComponents") {
      val result = graph.connectedComponents().vertices.cache()
      result.count()
      result
    }
    val componentDf = components.toDF("vid", "component").join(ids, "vid")
      .join(vertices.select("id", "type", "city"), "id").cache()
    val componentSummary = componentDf.groupBy("component").agg(
      count("*").as("sommets"),
      sum(when($"type" === "order", 1).otherwise(0)).as("commandes"),
      sum(when($"type" === "courier", 1).otherwise(0)).as("livreurs"),
      sum(when($"type" === "restaurant", 1).otherwise(0)).as("restaurants"),
      concat_ws(", ", array_sort(collect_set("city"))).as("villes")
    ).orderBy(desc("sommets"))
    println(s"Nombre de composantes connexes : ${componentSummary.count()}")
    componentSummary.show(10, false)
    componentDf.select("id", "component").write.mode("overwrite").parquet(s"$Base/graphx_composantes")
    componentSummary.write.mode("overwrite").parquet(s"$Base/graphx_composantes_resume")

    title("4. PageRank")
    val (ranks, prTime) = once("pageRank (tolerance 0.001)") {
      val result = graph.pageRank(0.001).vertices.cache()
      result.count()
      result
    }
    val rankDf = ranks.toDF("vid", "pagerank").join(ids, "vid")
      .join(vertices.select("id", "type", "label", "city"), "id").cache()
    println("Sommets les plus centraux :")
    rankDf.orderBy(desc("pagerank")).select($"label", $"type", $"city", round($"pagerank", 3).as("pagerank")).show(10, false)
    rankDf.groupBy("type")
      .agg(round(avg("pagerank"), 3).as("pagerank_moyen"), round(max("pagerank"), 3).as("pagerank_max"))
      .orderBy(desc("pagerank_moyen")).show()
    rankDf.select("id", "type", "label", "city", "pagerank").write.mode("overwrite").parquet(s"$Base/graphx_pagerank")

    title(s"5. Comparaison avec GraphFrames")
    val subsetEdges = edgeRdd(edges.filter($"city" === SubsetCity)).cache()
    subsetEdges.count()
    val subsetDegrees = Graph.fromEdges(subsetEdges, "").degrees.toDF("vid", "degree").join(ids, "vid")
      .select("id", "degree")
    subsetDegrees.write.mode("overwrite").parquet(s"$Base/graphx_degres_tanger")

    def compare(name: String, graphframes: DataFrame, graphx: DataFrame): Unit = {
      val joined = graphframes.select($"id", $"degree".as("graphframes"))
        .join(graphx.select($"id", $"degree".as("graphx")), Seq("id"), "full_outer")
      val oneSide = joined.filter($"graphframes".isNull || $"graphx".isNull).count()
      val different = joined.filter($"graphframes" =!= $"graphx").count()
      println(f"$name%-16s GraphFrames ${graphframes.count()}%6d sommets | GraphX ${graphx.count()}%6d sommets | " +
        s"d'un seul cote : $oneSide | degres differents : $different")
    }
    compare(SubsetCity, spark.read.parquet(s"$Base/graphframes_degres_tanger"), subsetDegrees)
    compare("graphe complet", spark.read.parquet(s"$Base/graphframes_degres"), degreeDf.select("id", "degree"))

    title("6. Temps")
    val graphxTimes = Seq(
      median("degres_graphe_complet") { graph.degrees.collect() },
      median(s"degres_${SubsetCity.toLowerCase}") { Graph.fromEdges(subsetEdges, "").degrees.collect() },
      ccTime,
      prTime
    ).toDF("mesure", "secondes_graphx")
    graphxTimes.write.mode("overwrite").parquet(s"$Base/temps_graphx")
    val graphframesTimes = spark.read.parquet(s"$Base/temps_graphframes").withColumnRenamed("secondes", "secondes_graphframes")
    graphxTimes.join(graphframesTimes, Seq("mesure"), "full_outer")
      .select($"mesure", round($"secondes_graphframes", 2).as("graphframes_s"), round($"secondes_graphx", 2).as("graphx_s"))
      .orderBy("mesure").show(false)
  }
}

Partie6GraphX.run(spark)
System.exit(0)
