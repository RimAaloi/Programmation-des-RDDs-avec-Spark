package ma.enset;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.SparkSession;
import scala.Tuple2;

import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class AnalyseLogsHDFS {
    public static void main(String[] args) {

        SparkSession spark = SparkSession.builder()
                .appName("AnalyseLogsHDFS")
                .master("spark://spark-master:7077") // master Spark dans Docker
                .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") // HDFS
                .getOrCreate();

        String inputPath = "hdfs://namenode:8020/user/root/access.log"; // fichier HDFS
        String outputPath = "hdfs://namenode:8020/user/root/resultats/analyse_logs"; // dossier sortie HDFS

        try {
            JavaRDD<String> lines = spark.sparkContext()
                    .textFile(inputPath, 1)
                    .toJavaRDD();

            System.out.println("Nombre de lignes lues: " + lines.count());

            JavaRDD<LogEntry> logEntries = lines.map(line -> parseLogLine(line))
                    .filter(entry -> entry != null);

            // 3️⃣ Statistiques de base
            long totalRequests = logEntries.count();
            long totalErrors = logEntries.filter(entry -> entry.getCodeHttp() >= 400).count();
            double percentErrors = ((double) totalErrors / totalRequests) * 100;

            System.out.println("Nombre total de requêtes : " + totalRequests);
            System.out.println("Nombre total d'erreurs : " + totalErrors);
            System.out.println("Pourcentage d'erreurs : " + percentErrors + "%");

            // 4️⃣ Top 5 IPs
            List<Tuple2<String, Long>> topIps = logEntries
                    .mapToPair(entry -> new Tuple2<>(entry.getIp(), 1L))
                    .reduceByKey(Long::sum)
                    .mapToPair(Tuple2::swap)
                    .sortByKey(false)
                    .mapToPair(Tuple2::swap)
                    .take(5);

            System.out.println("Top 5 IPs : " + topIps);

            // 5️⃣ Top 5 ressources demandées
            List<Tuple2<String, Long>> topRessources = logEntries
                    .mapToPair(entry -> new Tuple2<>(entry.getRessource(), 1L))
                    .reduceByKey(Long::sum)
                    .mapToPair(Tuple2::swap)
                    .sortByKey(false)
                    .mapToPair(Tuple2::swap)
                    .take(5);

            System.out.println("Top 5 ressources : " + topRessources);

            // 6️⃣ Répartition par code HTTP
            List<Tuple2<Integer, Long>> repartitionCodes = logEntries
                    .mapToPair(entry -> new Tuple2<>(entry.getCodeHttp(), 1L))
                    .reduceByKey(Long::sum)
                    .collect();

            System.out.println("Répartition par code HTTP : " + repartitionCodes);

            // Sauvegarde sur HDFS
            logEntries
                    .map(entry -> entry.toString())
                    .saveAsTextFile(outputPath);

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            spark.stop();
        }
    }

    public static class LogEntry {
        private String ip;
        private String dateHeure;
        private String methode;
        private String ressource;
        private int codeHttp;
        private long taille;

        public LogEntry(String ip, String dateHeure, String methode, String ressource, int codeHttp, long taille) {
            this.ip = ip;
            this.dateHeure = dateHeure;
            this.methode = methode;
            this.ressource = ressource;
            this.codeHttp = codeHttp;
            this.taille = taille;
        }

        public String getIp() { return ip; }
        public String getDateHeure() { return dateHeure; }
        public String getMethode() { return methode; }
        public String getRessource() { return ressource; }
        public int getCodeHttp() { return codeHttp; }
        public long getTaille() { return taille; }

        @Override
        public String toString() {
            return ip + " " + dateHeure + " " + methode + " " + ressource + " " + codeHttp + " " + taille;
        }
    }

    private static LogEntry parseLogLine(String line) {
        try {
            // Regex pour logs Apache
            String regex = "^(\\S+)\\s+\\S+\\s+\\S+\\s+\\[(.+?)\\]\\s+\"(\\S+)\\s+(\\S+)\\s+\\S+\"\\s+(\\d+)\\s+(\\d+)";
            Pattern pattern = Pattern.compile(regex);
            Matcher matcher = pattern.matcher(line);
            if (matcher.find()) {
                String ip = matcher.group(1);
                String dateHeure = matcher.group(2);
                String methode = matcher.group(3);
                String ressource = matcher.group(4);
                int codeHttp = Integer.parseInt(matcher.group(5));
                long taille = Long.parseLong(matcher.group(6));
                return new LogEntry(ip, dateHeure, methode, ressource, codeHttp, taille);
            }
        } catch (Exception e) {
            System.err.println("Erreur parsing : " + line);
        }
        return null;
    }
}
