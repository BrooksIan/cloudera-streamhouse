FROM node:22-alpine
WORKDIR /app
COPY package.json tsconfig.json ./
COPY src src
RUN npm install --no-audit --no-fund && npm run build
CMD ["node", "dist/poller.js"]
