FROM node:22-alpine

WORKDIR /usr/src/app

# 1. Dépendances
COPY package*.json tsconfig.json ./
RUN npm install

# 2. Code source
COPY src ./src

# 3. Build
RUN npm run build

# 4. Commande de démarrage
CMD ["npm", "run", "start"]
