// expand_companies_data.js

const ENDPOINT = "https://prom.ua/graphql";
const HEADERS = {
    "Content-Type": "application/json",
    "x-requested-with": "XMLHttpRequest",
    "x-language": "uk", 
    "x-source": "PORTAL"
};

const delay = ms => new Promise(res => setTimeout(res, ms));

const companyDetailQuery = `
    query GetPromCompany($id: Long!) {
      company(id: $id) {
        id name slug ageYears webSiteUrl contactPerson contactEmail addressText
        phones { number description }
        combinedOpinionStats { opinionPositivePercent }
      }
    }
`;

/**
 * Автоматизированное супер-скоростное обогащение данных с предварительной очисткой
 */
async function enrichCompanyData(dbPool, logger) {
    let connection;

    try {
        connection = await dbPool.getConnection();

        // 🧹 АВТОМАТИЧЕСКАЯ ОЧИСТКА: Сбрасываем старые профили перед стартом сессии
        logger("🧹 Автоматический сброс полей предыдущего парсинга...", 0);
        await connection.query(`
            UPDATE companies 
            SET name = NULL, slug = NULL, ageYears = NULL, pos_percent = NULL, 
                webSiteUrl = NULL, phones = NULL, contactPerson = NULL, 
                contactEmail = NULL, addressText = NULL
        `);
        logger("✅ База успешно подготовлена. Начинаем обогащение...", 0);

        // Считаем общее количество компаний
        const [totalRows] = await connection.query("SELECT COUNT(*) as total FROM companies");
        const totalToProcess = totalRows[0].total;
        let processedCount = 0; // После очистки всегда стартуем с нуля

        if (totalToProcess === 0) {
            logger("⚠️ В таблице companies нет записей для обработки!", 100);
            return { success: true, message: "No companies found", updated: 0 };
        }

        // Параллельность на максимум
        const concurrencySize = 20; 
        logger(`🏎️ Запуск супер-разгона (пачки по ${concurrencySize}). Всего к обработке: ${totalToProcess}`, 0);

        let hasMore = true;
        let successCount = 0;

        // Чистая функция работы с API
        async function fetchCompanyFromAPI(compId) {
            try {
                const response = await fetch(ENDPOINT, {
                    method: "POST",
                    headers: HEADERS,
                    body: JSON.stringify({
                        operationName: "GetPromCompany",
                        variables: { id: compId },
                        query: companyDetailQuery
                    })
                });
                const res = await response.json();
                return { status: 'ok', id: compId, data: res.data?.company };
            } catch (err) {
                return { status: 'error', id: compId };
            }
        }

        while (hasMore) {
            const [companies] = await connection.query(
                "SELECT id FROM companies WHERE name IS NULL LIMIT ?", 
                [concurrencySize]
            );

            if (companies.length === 0) {
                hasMore = false;
                break;
            }

            // Выстрел пачкой из 15 штук
            const promises = companies.map(row => fetchCompanyFromAPI(row.id));
            const results = await Promise.all(promises);

            // Последовательная фиксация пачки в БД
            for (const res of results) {
                processedCount++;
                const currentPercent = Math.round((processedCount / totalToProcess) * 100);

                // Обновление DOM каждые 500 итераций или на финише
                if (processedCount % 500 === 0 || processedCount === totalToProcess) {
                    logger(`📊 Прогресс: ${processedCount}/${totalToProcess}`, currentPercent);
                }

                if (res.status === 'error' || !res.data) {
                    if (res.id && !res.data) {
                        await connection.query("UPDATE companies SET name = 'NOT_FOUND_IN_API' WHERE id = ?", [res.id]);
                    }
                    continue;
                }

                const comp = res.data;
                let formattedPhones = null;
                if (comp.phones && comp.phones.length > 0) {
                    formattedPhones = comp.phones.map(p => {
                        const num = p.number ? p.number.trim() : '';
                        const desc = p.description ? p.description.trim() : '';
                        return desc ? `${num} ${desc}` : num;
                    }).filter(Boolean).join(' | ');
                }

                const sql = `
                    UPDATE companies 
                    SET name = ?, slug = ?, ageYears = ?, pos_percent = ?, webSiteUrl = ?, 
                        phones = ?, contactPerson = ?, contactEmail = ?, addressText = ?
                    WHERE id = ?
                `;

                const values = [
                    comp.name || null, comp.slug || null,
                    comp.ageYears !== undefined ? comp.ageYears : null,
                    comp.combinedOpinionStats?.opinionPositivePercent !== undefined ? comp.combinedOpinionStats.opinionPositivePercent : null,
                    comp.webSiteUrl || null, formattedPhones || null,
                    comp.contactPerson || null, comp.contactEmail || null, comp.addressText || null,
                    res.id
                ];

                await connection.query(sql, values);
                successCount++;
            }

            // Короткий зазор между пачками
            await delay(150); 
        }

        logger(`🏁 Конвейер успешно завершен! Профиль обогащен для ${successCount} компаний.`, 100);
        return { success: true, processed: processedCount, updated: successCount };

    } catch (e) {
        logger(`❌ Критическая ошибка: ${e.message}`, 0);
        return { error: e.message };
    } finally {
        if (connection) connection.release();
    }
}

module.exports = { enrichCompanyData };