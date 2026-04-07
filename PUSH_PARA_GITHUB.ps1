# 1) Crie o repositorio vazio no GitHub (sem README):
#    https://github.com/new?name=projeto-acelerometro-sandbox
# 2) Depois execute este script na mesma pasta:
Set-Location $PSScriptRoot
git push -u origin main
Write-Host "Concluido." -ForegroundColor Green
