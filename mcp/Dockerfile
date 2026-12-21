FROM python:3.12-slim
WORKDIR /app
COPY mcp/city_tools.py mcp/protocol.py mcp/server.py .
EXPOSE 8092
CMD ["python", "server.py"]
