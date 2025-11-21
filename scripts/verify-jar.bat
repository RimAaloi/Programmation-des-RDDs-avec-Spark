@echo off
echo Verification du JAR avec Maven...

REM Vérifier que le JAR est créé
if not exist "target\spark-tp1-1.0-SNAPSHOT.jar" (
    echo Le JAR n'existe pas. Creation en cours...
    mvn clean package
) else (
    echo Le JAR existe.
)

REM Vérifier la taille du JAR
for %%I in ("target\spark-tp1-1.0-SNAPSHOT.jar") do set size=%%~zI
echo Taille du JAR: %size% bytes

REM Vérifier avec Maven que les classes sont compilées
echo Verification des classes compilees...
if exist "target\classes\ma\enset" (
    echo ✓ Classes trouvees dans target/classes
    dir "target\classes\ma\enset"
) else (
    echo ✗ Classes non trouvees dans target/classes
)

pause