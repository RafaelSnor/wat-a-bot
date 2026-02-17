// mapear_instituciones.js
require('dotenv').config({ path: '../../.env' });

const mysql = require('mysql2/promise');
const axios = require('axios');
const { chromium } = require('playwright');

// Config DB (usa tu .env)
const pool = mysql.createPool({
  user: process.env.DB_USER,
  host: process.env.DB_HOST,
  database: process.env.DB_NAME,
  password: process.env.DB_PASSWORD,
  port: process.env.DB_PORT,
  waitForConnections: true,
  connectionLimit: 10,
});

// Parámetros
const GRAPHQL_URL = "https://busquedas.elperuano.pe/api/graphql";
const HEADERS = {
  "Content-Type": "application/json",
  Origin: "https://busquedas.elperuano.pe",
  Referer: "https://busquedas.elperuano.pe/",
};

// Query GraphQL (devuelve op y sector)
const GQL_QUERY = `
query Generic($fechaIni: String, $fechaFin: String, $tipoPublicacion: String, $ci: String, $start: Int) {
  results: getGenericPublication(
    fechaIni: $fechaIni
    fechaFin: $fechaFin
    tipoPublicacion: $tipoPublicacion
    ci: $ci
    start: $start
  ) {
    totalHits
    start
    hasNext
    paginatedBy
    hits {
      op
      sector
    }
  }
}
`;

const randDelay = (minSec, maxSec) =>
  new Promise((r) =>
    setTimeout(r, (Math.floor(Math.random() * (maxSec - minSec + 1)) + minSec) * 1000)
  );

async function fetchAllGraphQL(fecha) {
  const map = new Map();
  let start = 0;

  while (true) {
    const body = {
      query: GQL_QUERY,
      variables: {
        fechaIni: fecha,
        fechaFin: fecha,
        tipoPublicacion: "NL",
        ci: "ONLY",
        start,
      },
    };

    const res = await axios.post(GRAPHQL_URL, body, { headers: HEADERS });
    if (!res.data) break;
    const hits = res.data?.data?.results?.hits || [];
    if (!hits.length) break;

    for (const h of hits) {
      if (!h?.op) continue;
      const opClean = String(h.op).split("-")[0]; // quita sufijo -1,-2
      const sector = h.sector ?? null;
      map.set(opClean, sector);
    }

    const hasNext = res.data?.data?.results?.hasNext;
    if (!hasNext) break;

    start += res.data?.data?.results?.paginatedBy ?? hits.length ?? 10;

    // pausa 3–5s entre requests para evitar rate-limit
    await randDelay(3, 5);
  }

  return map; // Map<opClean, sector>
}

async function scrapeAndSave(fecha) {
  // 1) obtener mapa op->sector
  console.log(`Obteniendo datos GraphQL para ${fecha}...`);
  const sectoresMap = await fetchAllGraphQL(fecha);
  console.log(`GraphQL: ${sectoresMap.size} items obtenidos.`);

  // 2) scrapear HTML y armar lista de {op, nombre}
  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage();

  const encontrados = new Map(); // Map<op, nombre_institucion>

  // iterar paginación HTML por start=0,10,20,...
  for (let start = 0; ; start += 10) {
    const url = `https://busquedas.elperuano.pe/?fechaIni=${fecha}&fechaFin=${fecha}&tipoPublicacion=NL&ci=ONLY&start=${start}`;
    console.log(`Leyendo: ${url}`);
    await page.goto(url, { waitUntil: "networkidle" });

    // esperar que aparezca DOM dinámico (o seguir si no aparece)
    try {
      await page.waitForSelector(".card", { timeout: 10000 });
    } catch {
      // si no aparece ninguna card en esta página, asumimos fin
    }

    const tarjetas = await page.$$eval(".card", (cards) =>
      cards
        .map((card) => {
          // obtener nombre visible (varias opciones posibles)
          const titleEl =
            card.querySelector(".card-title") ||
            card.querySelector("h5") ||
            card.querySelector("h6") ||
            card.querySelector("strong");
          const nombre = titleEl?.innerText?.trim() || null;

          // buscar enlace que contenga /dispositivo/.../OP o href con op
          const link = Array.from(card.querySelectorAll("a")).find((a) =>
            /\/dispositivo\//.test(a.getAttribute("href") || "")
          );
          const href = link?.getAttribute("href") || "";
          const opMatch = href.match(/\/(\d+-\d+)$|(\d+)(?:-\d+)?$/);
          // intentar extraer número del OP
          let op = null;
          if (opMatch) {
            op = (opMatch[1] || opMatch[2] || "").replace(/-[0-9]+$/, "");
          } else {
            // fallback: buscar cualquier número en href
            const m = href.match(/(\d{6,})/);
            if (m) op = m[1];
          }

          return op && nombre ? { op: op.replace(/-\d+$/, ""), nombre: nombre.trim() } : null;
        })
        .filter(Boolean)
    );

    console.log(`  tarjetas leídas: ${tarjetas.length}`);

    if (!tarjetas.length) break; // fin paginación HTML

    for (const t of tarjetas) {
      if (!encontrados.has(t.op)) {
        encontrados.set(t.op, t.nombre.toUpperCase());
      }
    }

    // pausa aleatoria entre 3–5s entre páginas HTML
    await randDelay(3, 5);
  }

  await browser.close();

  // 3) guardar en BD: op, nombre_institucion, sector (buscado por op en sectoresMap)
  const conn = await pool.getConnection();
  try {
    let count = 0;
    for (const [op, nombre] of encontrados.entries()) {
      const sector = sectoresMap.has(op) ? sectoresMap.get(op) : null;
      await conn.execute(
        `INSERT INTO instituciones (op, nombre_institucion, sector)
         VALUES (?, ?, ?)
         ON DUPLICATE KEY UPDATE nombre_institucion = VALUES(nombre_institucion), sector = VALUES(sector)`,
        [op, nombre, sector]
      );
      count++;
    }
    console.log(`Guardados ${count} registros (op, nombre_institucion, sector).`);
  } finally {
    await conn.release();
  }
}

// Exportar función para uso en otros módulos
module.exports = {
    scrapeAndSave,
    fetchAllGraphQL
};

// Si se ejecuta directamente desde línea de comandos
if (require.main === module) {
    const fechaArg = process.argv[2];
    if (!fechaArg || !/^\d{8}$/.test(fechaArg)) {
        console.error("Uso: node mapear_instituciones.js AAAAMMDD");
        process.exit(1);
    }
    
    scrapeAndSave(fechaArg)
        .then(() => console.log("Fin."))
        .catch((e) => {
            console.error("Error:", e.message || e);
            process.exit(1);
        });
}

