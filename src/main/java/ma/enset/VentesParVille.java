package ma.enset;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.SparkSession;
import scala.Tuple2;

import java.util.List;

public class VentesParVille {
    public static void main(String[] args) {
        System.out.println("=== Démarrage de l'application VentesParVille ===");

        SparkSession spark = SparkSession.builder()
                .appName("VentesParVille")
                .master("spark://spark-master:7077")
                .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
                .getOrCreate();

        String inputPath = "/user/root/ventes.txt"; // Spark ajoute automatiquement fs
        String outputPath = "/user/root/resultats/ventes_par_ville";

        try {
            JavaRDD<String> lines = spark.read().textFile(inputPath).javaRDD();
            System.out.println("Nombre de lignes lues: " + lines.count());

            JavaPairRDD<String, Double> ventesParVille = lines
                    .map(line -> line.split("\\s+"))
                    .filter(parts -> parts.length >= 4)
                    .mapToPair(parts -> {
                        String ville = parts[1];  // index 1 = ville
                        double prix = Double.parseDouble(parts[3]);
                        return new Tuple2<>(ville, prix);
                    })
                    .reduceByKey(Double::sum);

            // Supprimer le dossier output si existe déjà
            spark.sparkContext().hadoopConfiguration().set("fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem");
            org.apache.hadoop.fs.FileSystem fs = org.apache.hadoop.fs.FileSystem.get(spark.sparkContext().hadoopConfiguration());
            org.apache.hadoop.fs.Path outPath = new org.apache.hadoop.fs.Path(outputPath);
            if (fs.exists(outPath)) {
                fs.delete(outPath, true);
            }

            ventesParVille.saveAsTextFile(outputPath);

            System.out.println("=== Total des ventes par ville ===");
            List<Tuple2<String, Double>> results = ventesParVille.collect();
            results.forEach(t -> System.out.println(t._1() + ": " + t._2()));

        } catch (Exception e) {
            System.err.println("Erreur lors de l'exécution:");
            e.printStackTrace();
        } finally {
            spark.stop();
        }
    }
}
