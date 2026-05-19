# Kafka Challenge - Detector de Fraude

Um projeto de desafio com Apache Kafka que implementa um sistema de detecção de fraude em tempo real usando Node.js e KafkaJS.

## 📋 Descrição

Este projeto demonstra a integração com Apache Kafka através de três serviços que trabalham juntos:

- **Orders Generator**: Gerador de ordens fictícias que produz eventos de pedidos
- **Fraud Detector**: Detector de fraude que consome eventos de pedidos e identifica atividades suspeitas
- **Security Service**: Serviço de segurança que processa alertas de fraude

## 🔧 Pré-requisitos

Antes de começar, certifique-se de ter instalado:

- **Node.js** (versão 14 ou superior)
- **pnpm** (versão 11.1.2 ou superior)
- **Apache Kafka** em execução localmente na porta `9092`

## 📦 Instalação

### 1. Instale as dependências

```bash
pnpm install
```

Este comando instalará todas as dependências do workspace, incluindo os três serviços.

### 2. Certifique-se que o Kafka está rodando

O projeto espera que o Kafka esteja disponível em `localhost:9092`.

Se você tiver Docker instalado, pode iniciar o Kafka com:

```bash
sh kafka-container.sh
```

## ▶️ Como rodar o projeto

### Executar serviços individualmente

**Orders Generator** (Produtor de pedidos):

```bash
pnpm --filter orders-generator start
```

**Fraud Detector** (Detector de fraude):

```bash
pnpm --filter fraud-detector start
```

**Security Service** (Serviço de segurança):

```bash
pnpm --filter security-service start
```

## 📊 Fluxo do Sistema

1. **Orders Generator** → Produz eventos de pedidos no tópico `order.created`
2. **Fraud Detector** → Consome os pedidos e identifica fraudes (total > R$ 5.000 em 5 minutos)
3. **Fraud Detector** → Publica alertas de fraude no tópico `order.fraud.alert`
4. **Security Service** → Consome os alertas de fraude e processa as ações

## 📁 Estrutura do Projeto

```
kafka/
├── orders-generator/          # Serviço gerador de pedidos
│   ├── index.js
│   └── package.json
├── fraud-detector/            # Serviço detector de fraude
│   ├── index.js
│   └── package.json
├── security-service/          # Serviço de segurança
│   ├── index.js
│   └── package.json
├── package.json               # Arquivo de configuração do workspace
├── pnpm-workspace.yaml        # Configuração do pnpm workspace
└── README.md                  # Este arquivo
```

## 🔌 Tópicos Kafka Utilizados

- **order.created**: Pedidos criados pelo Orders Generator
- **order.fraud.alert**: Alertas de fraude enviados pelo Fraud Detector

## 📝 Dependências Principais

- **kafkajs** (^2.2.4): Cliente Kafka para Node.js
- **@faker-js/faker**: Gerador de dados fictícios para testes
- **concurrently**: Executa múltiplos processos Node.js em paralelo

## 🛑 Troubleshooting

### Erro: "Connection refused"

Certifique-se de que o Apache Kafka está rodando em `localhost:9092`.

### Erro: "Topic does not exist"

Os tópicos devem ser criados manualmente no Kafka ou o KafkaJS tentará criá-los automaticamente (depende da configuração do broker).

## ✍️ Autor

Bruno Fukumori

## 📄 Licença

ISC
