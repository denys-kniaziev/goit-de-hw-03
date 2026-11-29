$ErrorActionPreference = 'Stop'
$windowsPath = $PSScriptRoot.Replace('\', '/')
$resolvedPath = wsl.exe -d Ubuntu -- wslpath -u $windowsPath
if ($LASTEXITCODE -ne 0) { throw 'Cannot resolve the repository path in WSL.' }
$linuxPath = $resolvedPath.Trim()
wsl.exe -d Ubuntu -- env SPARK_HOME=/home/denis/spark PYTHONPATH=/home/denis/spark/python:/home/denis/spark/python/lib/py4j-0.10.9.9-src.zip PYSPARK_PYTHON=/home/denis/spark-env311/bin/python /home/denis/spark-env311/bin/python "$linuxPath/main.py"
if ($LASTEXITCODE -ne 0) { throw 'PySpark analysis failed.' }
