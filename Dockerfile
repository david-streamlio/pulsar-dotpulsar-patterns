# Build + run the examples with zero local .NET install.
# Uses Microsoft's free, official .NET 8 SDK image (no license required).
FROM mcr.microsoft.com/dotnet/sdk:8.0

WORKDIR /app

# Restore first (better layer caching) ...
COPY src/PulsarPatterns/PulsarPatterns.csproj ./
RUN dotnet restore

# ... then build the rest.
COPY src/PulsarPatterns/ ./
RUN dotnet build -c Release -o /out

# Default broker = the 'pulsar' service on the compose network.
ENV PULSAR_SERVICE_URL=pulsar://localhost:6650

ENTRYPOINT ["dotnet", "/out/PulsarPatterns.dll"]
CMD ["list"]
