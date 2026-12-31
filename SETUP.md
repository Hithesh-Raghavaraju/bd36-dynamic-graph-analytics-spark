# Setup guide (Windows, PowerShell)

## 1. Install the tools

    winget install --id Git.Git --exact
    winget install --id Python.Python.3.12 --exact
    winget install --id EclipseAdoptium.Temurin.17.JDK --exact

Close PowerShell and open it again. Spark 3.5 needs Java 17 (not Java 21 or 25 here).

## 2. Get the code

The repo is private, so accept the GitHub invite first.

    git clone https://github.com/Hithesh-Raghavaraju/bd36-dynamic-graph-analytics-spark.git
    cd bd36-dynamic-graph-analytics-spark

## 3. Get the data

Create a `Data` folder inside the project and put these two files in it. Do not unzip them.

- https://snap.stanford.edu/data/wiki-talk-temporal.txt.gz
- https://snap.stanford.edu/data/higgs-activity_time.txt.gz

## 4. Install the Python packages

    py -3.12 -m venv .venv
    .venv\Scripts\python -m pip install -r requirements.txt

## 5. Test (run in every new PowerShell window before using Spark)

    $env:JAVA_HOME = (Get-ChildItem "$env:ProgramFiles\Eclipse Adoptium\jdk-17*")[0].FullName
    $env:PYSPARK_PYTHON = "$PWD\.venv\Scripts\python.exe"
    .venv\Scripts\python -c "from pyspark.sql import SparkSession; s = SparkSession.builder.master('local[*]').getOrCreate(); print(s.read.csv('Data/higgs-activity_time.txt.gz', sep=' ').count())"

It should print 563069. Warnings about `winutils` or `HADOOP_HOME` can appear on Windows.
Writing files or checkpoints from Spark may fail without extra Hadoop setup; WSL avoids this.
