@echo off
echo Starting FastDB Cluster with Metadata Service
echo =============================================

echo Starting Metadata Service (Zookeeper-like)...
cd cmd\metadata
start /B "MetadataService" go run metadata.go
cd ..\..

echo Waiting for metadata service to start...
timeout /t 3 /nobreak >nul

echo Starting 3-node FastDB cluster...
cd cmd\server

echo Starting Node 1 (Primary on port 8001)...
start /B "Node1-Primary" go run server.go 1 8001 true

echo Starting Node 2 (Backup on port 8002)...  
start /B "Node2-Backup" go run server.go 2 8002 false

echo Starting Node 3 (Backup on port 8003)...
start /B "Node3-Backup" go run server.go 3 8003 false

cd ..\..

echo.
echo Cluster startup initiated!
echo.
echo Services:
echo   Metadata Service: localhost:9000
echo   Node 1 (Primary): localhost:8001  
echo   Node 2 (Backup):  localhost:8002
echo   Node 3 (Backup):  localhost:8003
echo.
echo Log files:
echo   metadata.log - Metadata service
echo   node1.log - Node 1 
echo   node2.log - Node 2
echo   node3.log - Node 3
echo.
echo Wait 10-15 seconds for full cluster initialization...
echo.