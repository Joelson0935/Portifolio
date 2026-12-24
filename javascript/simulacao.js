// Simulação didática do PayFlow: Outbox Pattern e idempotência.
const el = (id) => document.getElementById(id);
const reais = (centavos) => (centavos / 100).toLocaleString("pt-BR", { style: "currency", currency: "BRL" });
const VALORES = [10000, 5000, 20000, 8000];
const INTERVALO_DO_RELAY = 1100;
const LINHAS_VISIVEIS = 4;

const estado = { kafkaNoAr: true, pagamentos: [], saldo: 0 };

const pendentes = () => estado.pagamentos.filter((p) => !p.publicado);

function avisar(texto) { el("aviso").textContent = texto; }

function desenhar() {
  const total = estado.pagamentos.length;
  const fila = pendentes().length;
  el("qtd").textContent = total;
  el("qtd-rotulo").textContent = total === 1 ? "pagamento" : "pagamentos";
  el("saldo").textContent = reais(estado.saldo);
  el("estado").textContent = estado.kafkaNoAr ? "No ar" : "Fora do ar";
  el("espera").textContent = fila === 0 ? "Nada na fila" : fila === 1 ? "1 evento esperando no banco" : `${fila} eventos esperando no banco`;
  el("alternar").textContent = estado.kafkaNoAr ? "Derrubar o Kafka" : "Ligar o Kafka";
  el("repetir").disabled = total === 0;
  el("fluxo").dataset.kafka = estado.kafkaNoAr ? "ligado" : "caiu";
  el("fluxo").classList.toggle("enviando", estado.kafkaNoAr && fila > 0);

  if (total === 0) return;
  el("outbox").replaceChildren(...estado.pagamentos.slice(-LINHAS_VISIVEIS).reverse().map((p) => {
    const linha = document.createElement("li");
    const valor = document.createElement("b");
    const situacao = document.createElement("span");
    valor.textContent = reais(p.valor);
    situacao.textContent = p.publicado ? "enviado" : "pendente";
    situacao.className = p.publicado ? "ok" : "espera";
    linha.append(valor, situacao);
    return linha;
  }));
}

function pagar() {
  const valor = VALORES[estado.pagamentos.length % VALORES.length];
  estado.pagamentos.push({ valor, publicado: false });
  avisar(estado.kafkaNoAr
    ? `Pagamento de ${reais(valor)} salvo com o evento, na mesma transação. Enviando ao Kafka.`
    : `Pagamento de ${reais(valor)} aceito, mesmo sem o Kafka. O evento ficou guardado no banco.`);
  desenhar();
}

function repetir() {
  const { valor } = estado.pagamentos.at(-1);
  avisar(`Mesma chave de idempotência: o sistema devolveu o pagamento original de ${reais(valor)}. Nada foi cobrado de novo.`);
}

function alternarKafka() {
  estado.kafkaNoAr = !estado.kafkaNoAr;
  const fila = pendentes().length;
  if (!estado.kafkaNoAr) avisar("O Kafka caiu. Agora faça um pagamento e veja o que acontece.");
  else avisar(fila ? "O Kafka voltou. Os eventos guardados estão sendo enviados, em ordem." : "O Kafka voltou, e não havia nada pendente.");
  desenhar();
}

function publicarProximo() {
  const [evento] = pendentes();
  if (!estado.kafkaNoAr || !evento) return;
  evento.publicado = true;
  const cashback = Math.round(evento.valor * 0.02);
  estado.saldo += cashback;
  if (pendentes().length === 0) avisar(`Evento entregue: ${reais(cashback)} de cashback creditados. Nenhum evento se perdeu.`);
  desenhar();
}

el("pagar").addEventListener("click", pagar);
el("repetir").addEventListener("click", repetir);
el("alternar").addEventListener("click", alternarKafka);
setInterval(publicarProximo, INTERVALO_DO_RELAY);
desenhar();
