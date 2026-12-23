// Pedali.ma - Partie 6 (2/3) : analyse du réseau stations-trajets avec GraphX (Scala, API RDD)
// Rim BRIDILA & Abdellah ELOUALI
//
// Lancement (voir scripts/run_graphx.sh) :
//   spark-shell --master spark://spark-master:7077 ... -i /workspace/graphx/PedaliGraphX.scala
// Entrées  : Parquet exportés par partie6_graphframes.py  (lake/gold/graph_input/{vertices,edges})
// Sorties  : lake/gold/graph_analysis/ (partitionné par city et result_type, même schéma que GraphFrames)
// Versions : Spark 3.5.3, Scala 2.12.18, GraphX inclus dans Spark (spark-graphx_2.12-3.5.3.jar)

import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.shuffle.partitions", "8")
val lakeRoot = sys.env.getOrElse("PEDALI_LAKE", "s3a://lake")
val inDir    = s"$lakeRoot/gold/graph_input"
val outDir   = s"$lakeRoot/gold/graph_analysis"

case class Res(city: String, result_type: String, station_id: String, related_station_id: String, period: String,
               metric: String, value: Double, rank: Int, details: String)
val results  = scala.collection.mutable.ArrayBuffer[Res]()
val timings  = scala.collection.mutable.LinkedHashMap[String, Double]()
def timed[T](label: String)(f: => T): T = {
  val t0 = System.nanoTime(); val r = f
  val s = (System.nanoTime() - t0) / 1e9; timings(label) = math.round(s * 1000) / 1000.0
  println(f"  [$label] $s%.3f s"); r
}

// ------------------------------------------------------------------ 1. Graph(verticesRDD, edgesRDD)
val vdf = spark.read.parquet(s"$inDir/vertices")
val edf = spark.read.parquet(s"$inDir/edges")

// un VertexId numérique unique (Long) par station : indice dans la liste triée des identifiants
val stationRows = vdf.select("id", "city", "zone_type", "capacity", "name").rdd
  .map(r => (r.getString(0), r.getString(1), r.getString(2), if (r.isNullAt(3)) 0 else r.getInt(3)))
  .sortBy(_._1).zipWithIndex().cache()
val vertices: RDD[(VertexId, (String, String, String, Int))] = stationRows.map { case (s, i) => (i, s) }
val idMap = sc.broadcast(stationRows.map { case (s, i) => (s._1, i) }.collectAsMap())   // id texte -> VertexId (400 stations)

// arêtes par couple de stations (somme des périodes) ; attribut = nombre de trajets
val edges: RDD[Edge[Long]] = edf.groupBy("src", "dst").agg(sum("nb_trips").as("nb_trips")).rdd
  .map(r => Edge(idMap.value(r.getString(0)), idMap.value(r.getString(1)), r.getLong(2)))
val graph = Graph(vertices, edges).cache()
println(s"GraphX : ${graph.numVertices} sommets, ${graph.numEdges} arêtes")

val vinfo = vertices.collectAsMap()                       // petit : 400 stations
val cityOf = (v: VertexId) => vinfo(v)._2
val sid    = (v: VertexId) => vinfo(v)._1

// ------------------------------------------------------------------ 2. Degrés (non pondérés et pondérés)
val inDeg  = timed("gx_degrees")(graph.inDegrees.collectAsMap())
val outDeg = graph.outDegrees.collectAsMap()
val wIn    = graph.aggregateMessages[Long](c => c.sendToDst(c.attr), _ + _).collectAsMap()
val wOut   = graph.aggregateMessages[Long](c => c.sendToSrc(c.attr), _ + _).collectAsMap()
for ((v, _) <- vinfo) {
  val c = cityOf(v)
  Seq(("in_degree", inDeg.getOrElse(v, 0).toDouble), ("out_degree", outDeg.getOrElse(v, 0).toDouble),
      ("trips_in", wIn.getOrElse(v, 0L).toDouble), ("trips_out", wOut.getOrElse(v, 0L).toDouble))
    .foreach { case (m, x) => results += Res(c, "degrees_gx", sid(v), "", "all", m, x, 0, "") }
}

// ------------------------------------------------------------------ 3. PageRank (10 itérations, reset 0.15) et version convergente
val pr = timed("gx_pagerank")(graph.staticPageRank(10, 0.15).vertices.cache()); pr.count()
val prMap = pr.collectAsMap()
vinfo.keys.groupBy(cityOf).foreach { case (c, vs) =>
  vs.toSeq.sortBy(v => -prMap.getOrElse(v, 0.0)).zipWithIndex.foreach { case (v, i) =>
    results += Res(c, "pagerank_gx", sid(v), "", "all", "pagerank", prMap.getOrElse(v, 0.0), i + 1, "") }
}
val prConv = timed("gx_pagerank_convergence")(graph.pageRank(0.0001, 0.15).vertices.collectAsMap())
println(s"PageRank convergent (tol 1e-4) : somme = ${prConv.values.sum}, statique 10 iter : somme = ${prMap.values.sum}")

// ------------------------------------------------------------------ 4. Composantes connexes
val cc = timed("gx_connected_components")(graph.connectedComponents().vertices.collectAsMap())
val ccSize = cc.values.groupBy(identity).map { case (k, v) => (k, v.size) }
cc.foreach { case (v, comp) => results += Res(cityOf(v), "components_gx", sid(v), "", "all", "taille_composante", ccSize(comp).toDouble, 0, s"""{"component": $comp}""") }
println("Composantes connexes par ville (sommets isolés = stations sans trajet) :")
cc.groupBy { case (v, _) => cityOf(v) }.toSeq.sortBy(_._1).foreach { case (c, m) =>
  val sizes = m.values.groupBy(identity).map(_._2.size).toSeq.sorted.reverse
  println(f"  $c%-11s ${sizes.size}%3d composantes, la plus grande : ${sizes.head}%d stations") }

// ------------------------------------------------------------------ 5. Plus courts chemins vers les gares principales de Casablanca et Rabat
// gare principale = station de type « gare » dont le nom contient « principale » ; à défaut, la gare la plus centrale (PageRank)
val gareNames = vdf.select("id", "name").rdd.map(r => (r.getString(0), Option(r.getString(1)).getOrElse(""))).collectAsMap()
def mainGare(city: String): Option[VertexId] = {
  val gares = vinfo.filter { case (_, a) => a._2 == city && a._3 == "gare" }.keys.toSeq
  gares.find(v => gareNames.getOrElse(sid(v), "").toLowerCase.contains("principale"))
    .orElse(gares.sortBy(v => -prMap.getOrElse(v, 0.0)).headOption)
}
val landmarks = Seq("Casablanca", "Rabat").flatMap(mainGare)
println(s"Stations de référence : ${landmarks.map(sid).mkString(", ")}")
val sp = timed("gx_shortest_paths")(ShortestPaths.run(graph, landmarks).vertices.collect())
sp.foreach { case (v, m) => m.foreach { case (lm, hops) =>
  results += Res(cityOf(v), "shortest_paths_gx", sid(v), sid(lm), "all", "hops", hops.toDouble, 0, "") } }
landmarks.foreach { lm =>
  val d = sp.flatMap { case (v, m) => m.get(lm).map(h => (v, h)) }
  val c = cityOf(lm)
  println(s"  vers ${sid(lm)} (${c}) : ${d.length} stations atteignent la gare sur ${vinfo.count(_._2._2 == c)} ; " +
          s"distance moyenne ${"%.2f".format(d.map(_._2).sum.toDouble / math.max(d.length, 1))} trajets, max ${if (d.isEmpty) 0 else d.map(_._2).max}")
}

// ------------------------------------------------------------------ 6. Écriture Parquet (city, result_type)
timings.foreach { case (k, s) => results += Res("ALL", "timing", "", "", "", s"graphx:$k", s, 0, "") }
val out = results.toSeq.toDF()
out.write.mode("overwrite").option("partitionOverwriteMode", "dynamic").partitionBy("city", "result_type").parquet(outDir)
println(s"Résultats GraphX écrits dans $outDir")
out.groupBy("result_type").count().orderBy("result_type").show(truncate = false)
println("Top 5 PageRank GraphX par ville :")
vinfo.keys.groupBy(cityOf).toSeq.sortBy(_._1).foreach { case (c, vs) =>
  println(s"  $c : " + vs.toSeq.sortBy(v => -prMap.getOrElse(v, 0.0)).take(5).map(v => f"${sid(v)} (${prMap(v)}%.3f)").mkString(", ")) }
sys.exit(0)
