FROM python:3.12-slim
WORKDIR /app
COPY chat/mcp_client.py chat/planner.py chat/server.py chat/skills.py agent/ossie.py .
COPY chat/skills ./skills
EXPOSE 8093
CMD ["python", "server.py"]
