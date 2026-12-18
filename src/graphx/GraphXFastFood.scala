// Partie 6 : traitement GraphX en Scala (degrés, composantes, PageRank)
// Partie 6 : analyse du graphe FastFood.ma avec GraphX (Scala / RDD)
// Lit les sommets et les arêtes exportés en Parquet par le notebook partie6_graphes.ipynb.
// Lancement : spark-shell -i GraphXFastFood.scala (fait par la section 9 du notebook)
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object GraphXFastFood {

  // Durée médiane (en secondes) de plusieurs exécutions
  def mediane(n: Int)(bloc: => Unit): Double = {
    val durees = (1 to n).map { _ =>
      val t0 = System.nanoTime()
      bloc
      (System.nanoTime() - t0) / 1e9
    }.sorted
    durees(n / 2)
  }

  def chrono[T](bloc: => T): (T, Double) = {
    val t0 = System.nanoTime()
    val resultat = bloc
    (resultat, (System.nanoTime() - t0) / 1e9)
  }

  def run(spark: SparkSession, base: String, ville: String): Unit = {
    import spark.implicits._
    val sommets = spark.read.parquet(base + "vertices/")
    val aretes = spark.read.parquet(base + "edges/")

    // 1. Identifiants texte -> VertexId numériques uniques (Long)
    val correspondance: RDD[(String, VertexId)] =
      sommets.select("id").as[String].rdd.sortBy(identity).zipWithIndex()
        .persist(StorageLevel.MEMORY_AND_DISK)

    val verticesRDD: RDD[(VertexId, (String, String))] =
      sommets.select("id", "type").as[(String, String)].rdd
        .join(correspondance)
        .map { case (id, (typ, num)) => (num, (id, typ)) }

    def construireAretes(df: org.apache.spark.sql.DataFrame): RDD[Edge[String]] =
      df.select("src", "dst", "relation").as[(String, String, String)].rdd
        .map { case (src, dst, rel) => (src, (dst, rel)) }
        .join(correspondance)
        .map { case (_, ((dst, rel), numSrc)) => (dst, (numSrc, rel)) }
        .join(correspondance)
        .map { case (_, ((numSrc, rel), numDst)) => Edge(numSrc, numDst, rel) }

    // 2. Graphe complet
    val graph = Graph(verticesRDD, construireAretes(aretes), ("inconnu", "inconnu"),
      StorageLevel.MEMORY_AND_DISK, StorageLevel.MEMORY_AND_DISK)
    println(s"GraphX : ${graph.numVertices} sommets, ${graph.numEdges} aretes")

    // 3. Degrés, composantes connexes et PageRank
    val (degres, tDegres) = chrono { val d = graph.degrees.cache(); d.count(); d }
    val (composantes, tCC) = chrono { val c = graph.connectedComponents().vertices.cache(); c.count(); c }
    val (rangs, tPR) = chrono { val r = graph.pageRank(0.001).vertices.cache(); r.count(); r }

    val mesures = graph.vertices
      .leftJoin(degres) { case (_, (id, typ), d) => (id, typ, d.getOrElse(0)) }
      .leftJoin(composantes) { case (_, (id, typ, d), c) => (id, typ, d, c.getOrElse(-1L)) }
      .leftJoin(rangs) { case (_, (id, typ, d, c), r) => (id, typ, d, c, r.getOrElse(0.0)) }
      .map { case (num, (id, typ, d, c, r)) => (num, id, typ, d, c, r) }
      .toDF("vertex_id", "id", "type", "degree", "component", "pagerank")
      .persist(StorageLevel.MEMORY_AND_DISK)

    println("\n=== Composantes connexes ===")
    mesures.groupBy("component").agg(count(lit(1)).as("sommets"))
      .orderBy(desc("sommets")).show(5, false)
    println("nombre de composantes : " + mesures.select("component").distinct().count())

    println("\n=== Centralite : PageRank, 10 premiers sommets ===")
    mesures.select(col("id"), col("type"), col("degree"), round(col("pagerank"), 2).as("pagerank"))
      .orderBy(desc("pagerank"), col("id")).show(10, false)

    println("=== PageRank : 5 premiers restaurants ===")
    mesures.where("type = 'restaurant'")
      .select(col("id"), col("degree"), round(col("pagerank"), 2).as("pagerank"))
      .orderBy(desc("pagerank"), col("id")).show(5, false)

    mesures.coalesce(1).write.mode("overwrite").parquet(base + "graphx_metrics/")

    // 4. Sous-ensemble commun avec GraphFrames : les arêtes d'une seule ville
    val aretesVille = construireAretes(aretes.where(col("city") === ville))
    val sousGraphe = Graph.fromEdges(aretesVille, "",
      StorageLevel.MEMORY_AND_DISK, StorageLevel.MEMORY_AND_DISK)
    sousGraphe.edges.count()
    sousGraphe.vertices.count()
    // new GraphOps : recalcul complet à chaque mesure (graph.degrees est mémorisé)
    val tSous = mediane(5) { new GraphOps(sousGraphe).degrees.map(_._2.toLong).sum() }
    sousGraphe.degrees.join(correspondance.map(_.swap))
      .map { case (_, (d, id)) => (id, d) }.toDF("id", "degree_graphx")
      .coalesce(1).write.mode("overwrite").parquet(base + "degrees_graphx/")

    println("=== Temps GraphX (secondes) ===")
    val temps = Seq(
      ("degres (graphe complet)", tDegres), ("composantes connexes", tCC),
      ("pagerank (tol = 0.001)", tPR), (s"degres ($ville, mediane de 5)", tSous)
    ).toDF("calcul", "secondes")
    temps.withColumn("secondes", round(col("secondes"), 2)).show(false)
    temps.coalesce(1).write.mode("overwrite").parquet(base + "graphx_times/")
  }
}

spark.sparkContext.setLogLevel("ERROR")
val statut = try {
  GraphXFastFood.run(spark, sys.env("GRAPH_PATH"), sys.env.getOrElse("GRAPH_VILLE", "Casablanca"))
  println("GRAPHX TERMINE")
  0
} catch { case e: Throwable => e.printStackTrace(); 1 }
System.exit(statut)
