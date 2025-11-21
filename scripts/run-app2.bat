@echo off
echo Execution de l'application 2: Ventes par ville et annee

REM Vérifier que les containers sont en cours d'exécution
echo Verification des containers...
docker ps

REM Executer la deuxieme application
echo Lancement de l'application Spark...
docker exec -it spark-master /opt/spark/bin/spark-submit ^
    --master spark://spark-master:7077 ^
    --class ma.enset.VentesParVilleAnnee ^
    /opt/spark-apps/spark-tp1-1.0-SNAPSHOT.jar

echo.
echo Affichage des resultats...
docker exec namenode hdfs dfs -cat /user/root/resultats/ventes_par_ville_annee/part-*

pause