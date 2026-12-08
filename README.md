# Sincronização Distribuída com Broker MQTT / Mosquitto (TP03)

Trabalho prático desenvolvido em dupla na disciplina de **Sistemas Distribuídos** da **Universidade Federal de Ouro Preto (UFOP)**, evoluindo a arquitetura distribuída construída ao longo dos TPs 01, 02 e 03 para comunicação assíncrona e sincronização de estado entre nós hospitalares via protocolo **MQTT (Eclipse Mosquitto)**.

## Autoria e Divisão de Responsabilidades

* **Ciro Junio ([github.com/CiroJunio](https://github.com/CiroJunio)):**
  * Provisionamento e configuração da infraestrutura distribuída em máquinas virtuais (VMs) e rede entre os nós.
  * Desenvolvimento do código base nos **TP 01 e TP 02**, incluindo a modelagem dos nós **Hospitais**, estruturação das **mensagens** trocadas entre processos e regras de atualização de estado.
  * Integração e validação dos cenários de publicação/assinatura (Pub/Sub) no broker Mosquitto, testes de sincronização entre nós e documentação técnica.
* **Thalles Felipe ([github.com/ThallesFelipe](https://github.com/ThallesFelipe)):**
  * Implementação e consolidação da camada de sincronização via Mosquitto no **TP 03** e manutenção do repositório upstream.

## Arquitetura e Fluxo do Sistema

1. **Topologia em Máquinas Virtuais:** nós independentes representando unidades hospitalares comunicando-se em rede isolada com um broker MQTT central (Eclipse Mosquitto).
2. **Mensageria Assíncrona (Pub/Sub):** cada hospital publica eventos e atualizações de estado em tópicos MQTT estruturados e assina os tópicos relevantes para manter consistência entre as réplicas.
3. **Evolução Incremental (TP01 -> TP02 -> TP03):** transição da comunicação direta e coordenação básica entre processos (hospitais e mensagens) para desacoplamento via broker de mensagens com suporte a reconexão e sincronização de estado.

## Como Executar

1. Inicie o broker **Eclipse Mosquitto** na máquina designada como servidor (porta padrão `1883`):
   `mosquitto -v`
2. Configure o endereço IP do broker nos nós das máquinas virtuais (ou ambiente local).
3. Execute os processos dos nós hospitalares conforme os arquivos fontes do repositório para iniciar a publicação e o consumo das mensagens de sincronização.
