# 2026-12-09(수) [로컬 docker compose로 API를 실행하려고] 백엔드 이미지 추가
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY src/Maps.Api/Maps.Api.csproj src/Maps.Api/
RUN dotnet restore src/Maps.Api/Maps.Api.csproj
COPY src/ src/
RUN dotnet publish src/Maps.Api/Maps.Api.csproj -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app .
ENV ASPNETCORE_URLS=http://+:8080
ENTRYPOINT ["dotnet", "Maps.Api.dll"]
