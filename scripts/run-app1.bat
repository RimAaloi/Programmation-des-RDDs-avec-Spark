@echo off
echo Execution de l'application 1: Ventes par ville

REM Vérifier que le JAR existe
if not exist "target\spark-tp1-1.0-SNAPSHOT.jar" (
    echo ERREUR: Le fichier JAR n'existe pas!
    echo Compilation en cours...
    call mvn clean package
)

REM Vérifier que les containers sont en cours d'exécution
echo Verification des containers...
docker ps

REM Supprimer l'ancien fichier/dossier dans le container
echo Nettoyage du container...
docker exec spark-master rm -rf /opt/spark-apps/spark-tp1-1.0-SNAPSHOT.jar

REM Copier le JAR vers le container spark-master
echo Copie du JAR vers spark-master...
docker cp target/spark-tp1-1.0-SNAPSHOT.jar spark-master:/opt/spark-apps/

REM Vérifier que le JAR est copié
echo Verification du JAR dans le container...
docker exec spark-master ls -la /opt/spark-apps/spark-tp1-1.0-SNAPSHOT.jar

REM Vérifier le contenu dans le container avec unzip (disponible dans spark image)
echo Verification du contenu dans le container...
docker exec spark-master unzip -l /opt/spark-apps/spark-tp1-1.0-SNAPSHOT.jar | findstr "ma/enset"

REM Executer la premiere application
echo Lancement de l'application Spark...
docker exec -it spark-master /opt/spark/bin/spark-submit ^
    --master spark://spark-master:7077 ^
    --class ma.enset.VentesParVille ^
    /opt/spark-apps/spark-tp1-1.0-SNAPSHOT.jar

echo.
echo Affichage des resultats...
docker exec spark-namenode-1 hdfs dfs -cat /user/root/resultats/ventes_par_ville/part-*

pause