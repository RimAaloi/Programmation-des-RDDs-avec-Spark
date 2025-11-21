package ma.enset;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.SparkSession;
import scala.Tuple2;

import java.util.List;

public class VentesParVilleAnnee {
    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("VentesParVilleAnnee")
                .master("spark://spark-master:7077")
                .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
                .getOrCreate();

        String inputPath = "/user/root/ventes.txt";
        String outputPath = "/user/root/resultats/ventes_par_ville_annee";

        try {
            JavaRDD<String> lines = spark.read().textFile(inputPath).javaRDD();

            JavaPairRDD<Tuple2<String, String>, Double> ventesParVilleAnnee = lines
                    .map(line -> line.split("\\s+"))
                    .filter(parts -> parts.length >= 4)
                    .mapToPair(parts -> {
                        String date = parts[0];
                        String annee = date.split("-")[0];
                        String ville = parts[1];
                        double prix = Double.parseDouble(parts[3]);
                        return new Tuple2<>(new Tuple2<>(ville, annee), prix);
                    })
                    .reduceByKey(Double::sum);

            // Supprimer le dossier output si existe déjà
            spark.sparkContext().hadoopConfiguration().set("fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem");
            org.apache.hadoop.fs.FileSystem fs = org.apache.hadoop.fs.FileSystem.get(spark.sparkContext().hadoopConfiguration());
            org.apache.hadoop.fs.Path outPath = new org.apache.hadoop.fs.Path(outputPath);
            if (fs.exists(outPath)) {
                fs.delete(outPath, true);
            }

            ventesParVilleAnnee.saveAsTextFile(outputPath);

            System.out.println("=== Total des ventes par ville et par année ===");
            List<Tuple2<Tuple2<String, String>, Double>> results = ventesParVilleAnnee.collect();
            results.forEach(t -> System.out.println("Ville: " + t._1()._1() +
                    ", Année: " + t._1()._2() +
                    ", Total: " + t._2()));

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            spark.stop();
        }
    }
}
