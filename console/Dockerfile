FROM node:22-alpine
WORKDIR /app
COPY package.json ./
COPY packages/types/package.json packages/types/
COPY bff/package.json bff/
COPY ui/package.json ui/
RUN npm install --workspace-all --no-audit --no-fund
COPY packages/types packages/types
COPY bff bff
COPY ui ui
RUN npm run build --workspace @streamhouse/types && npm run build --workspace bff && npm run build --workspace ui
EXPOSE 8200
CMD ["node", "bff/dist/server.js"]
