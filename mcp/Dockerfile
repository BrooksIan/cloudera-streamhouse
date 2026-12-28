FROM python:3.12-slim
WORKDIR /app
COPY mcp/city_tools.py mcp/protocol.py mcp/server.py agent/replay.py agent/detector.py agent/fusion.py agent/ossie.py governance/policy.py .
EXPOSE 8092
CMD ["python", "server.py"]
