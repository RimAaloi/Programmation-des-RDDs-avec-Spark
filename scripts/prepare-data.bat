@echo off
echo Preparation des donnees...

REM Creer le fichier de ventes d'exemple
echo 2023-01-15 Paris Laptop 1200.50 > ventes.txt
echo 2023-01-16 Lyon Smartphone 800.00 >> ventes.txt
echo 2023-02-10 Paris Tablet 450.75 >> ventes.txt
echo 2023-02-15 Marseille Laptop 1100.00 >> ventes.txt
echo 2023-03-20 Lyon Headphones 150.25 >> ventes.txt
echo 2023-03-25 Paris Smartphone 750.50 >> ventes.txt
echo 2024-01-10 Marseille Tablet 500.00 >> ventes.txt
echo 2024-02-15 Lyon Laptop 1150.00 >> ventes.txt
echo 2024-03-20 Paris Smartphone 780.00 >> ventes.txt

REM Copier le fichier vers le container namenode
docker cp ventes.txt namenode:/tmp/ventes.txt

REM Creer le repertoire dans HDFS et copier le fichier
docker exec namenode hdfs dfs -mkdir -p /user/root
docker exec namenode hdfs dfs -put /tmp/ventes.txt /user/root/ventes.txt
docker exec namenode hdfs dfs -ls /user/root/

echo Donnees preparees avec succes!
pause