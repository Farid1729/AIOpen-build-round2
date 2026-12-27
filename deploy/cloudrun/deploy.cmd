@echo off
setlocal

set "SDK_BIN=%LOCALAPPDATA%\Google\Cloud SDK\google-cloud-sdk\bin"
set "GCLOUD=%SDK_BIN%\gcloud.cmd"
if not exist "%GCLOUD%" (
    echo Google Cloud CLI was not found at "%GCLOUD%".
    exit /b 1
)
set "PATH=%SDK_BIN%;%PATH%"

set "PROJECT_ID=%~1"
set "REGION=%~2"
if not defined REGION set "REGION=us-central1"
if not defined PROJECT_ID (
    for /f "delims=" %%P in ('"%GCLOUD%" config get-value project 2^>nul') do set "PROJECT_ID=%%P"
)
if not defined PROJECT_ID (
    echo Pass a project ID or configure the active gcloud project.
    exit /b 1
)

for /f "delims=" %%T in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMddHHmmss"') do set "IMAGE_TAG=demo-%%T"
set "IMAGE=%REGION%-docker.pkg.dev/%PROJECT_ID%/blinkut/blinkut:%IMAGE_TAG%"

call "%GCLOUD%" services enable run.googleapis.com artifactregistry.googleapis.com --project=%PROJECT_ID% --quiet
if errorlevel 1 exit /b 1

call "%GCLOUD%" artifacts repositories describe blinkut --location=%REGION% --project=%PROJECT_ID% --format="value(name)" >nul 2>nul
if errorlevel 1 (
    call "%GCLOUD%" artifacts repositories create blinkut --repository-format=docker --location=%REGION% --project=%PROJECT_ID% --description="Blinkut non-production demo images" --quiet
    if errorlevel 1 exit /b 1
)

docker build --platform linux/amd64 --tag "%IMAGE%" .
if errorlevel 1 exit /b 1

call "%GCLOUD%" auth configure-docker %REGION%-docker.pkg.dev --quiet
if errorlevel 1 exit /b 1
docker push "%IMAGE%"
if errorlevel 1 exit /b 1

call "%GCLOUD%" run deploy blinkut-demo --project=%PROJECT_ID% --region=%REGION% --image="%IMAGE%" --platform=managed --allow-unauthenticated --port=8080 --cpu=1 --memory=512Mi --concurrency=80 --min=1 --max=1 --no-cpu-throttling --set-env-vars="AUTH_REQUIRED=true,EVAL_ENABLED=true,MAX_WRITE_RPS=3000,PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test" --quiet
if errorlevel 1 exit /b 1

for /f "delims=" %%U in ('call "%GCLOUD%" run services describe blinkut-demo --project=%PROJECT_ID% --region=%REGION% --format="value(status.url)"') do set "SERVICE_URL=%%U"
if not defined SERVICE_URL (
    echo Deployment completed, but the service URL could not be retrieved.
    exit /b 1
)

echo Demo URL: %SERVICE_URL%
endlocal
