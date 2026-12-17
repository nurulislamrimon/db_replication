FROM node:24-alpine
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY server.mjs index.html ./
CMD ["node", "server.mjs"]
