// products_parsing.js

const ENDPOINT = "https://prom.ua/graphql";
const HEADERS = {
    "Content-Type": "application/json",
    "x-requested-with": "XMLHttpRequest",
    "x-language": "uk",
    "x-source": "PORTAL"
};

const delay = ms => new Promise(res => setTimeout(res, ms));

const catalogQuery = `
    query GetCatalogPage($alias: String!, $params: Any, $limit: Int, $offset: Int) {
        categoryListing(alias: $alias, params: $params, limit: $limit, offset: $offset) {
            page {
                products {
                    product {
                        id
                        name
                        ordersCount
                        urlText
                    }
                }
            }
        }
    }
`;

/**
 * Парсинг товаров на основе очищенного alias из URL
 */
async function parseProducts(dbPool, logger) {
    let connection;
    const TARGET_CATEGORY_ID = 11107;
    const PER_PAGE = 48;
    const CONCURRENCY_SIZE = 20; 

    try {
        connection = await dbPool.getConnection();

        logger("🧹 Очистка таблицы products перед запуском парсинга...", 0);
        await connection.query("TRUNCATE TABLE products");

        // Вытаскиваем URL из твоей таблицы
        const [categories] = await connection.query(
            "SELECT url FROM categories WHERE id = ? LIMIT 1", 
            [TARGET_CATEGORY_ID]
        );

        if (categories.length === 0 || !categories[0].url) {
            logger(`❌ Ошибка: Категория с ID ${TARGET_CATEGORY_ID} не найдена в БД!`, 100);
            return { error: "Category URL not found" };
        }

        const rawUrl = categories[0].url; // "/ua/Prilipateli"
        
        // 🛠 Формируем правильный алиас для GraphQL:
        // 1. Приводим к нижнему регистру (Пром в API ждет маленькие буквы: prilipateli)
        // 2. Убираем префикс /ua/ и ведущие слэши, оставляя только чистый ключ категории
        let cleanedAlias = rawUrl.toLowerCase().replace(/^\/ua\//, '/').replace(/^\//, '').split(';')[0];

        logger(`📦 Исходный URL: ${rawUrl} -> Сформирован alias для API: ${cleanedAlias}`, 0);

        // --- ТЕСТОВЫЙ ОДИНОЧНЫЙ ЗАПРОС ---
        try {
            const testResponse = await fetch(ENDPOINT, {
                method: "POST",
                headers: HEADERS,
                body: JSON.stringify({
                    operationName: "GetCatalogPage",
                    variables: {
                        alias: cleanedAlias, // Передаем полностью lowercase строку (например, "prilipateli")
                        limit: PER_PAGE,
                        offset: 0,
                        params: { page: "1", binary_filters: [] }
                    },
                    query: catalogQuery
                })
            });

            const testResult = await testResponse.json();
            
            if (testResult.errors) {
                logger(`❌ Пром вернул ошибку GraphQL: ${JSON.stringify(testResult.errors)}`, 0);
            } else {
                const testProducts = testResult.data?.categoryListing?.page?.products || [];
                logger(`📡 Тестовый запрос: найдено товаров на 1-й стр: ${testProducts.length}`, 0);
            }
        } catch (testErr) {
            logger(`❌ Ошибка сетевого запроса: ${testErr.message}`, 0);
        }
        // --- КОНЕЦ ТЕСТА ---

        async function fetchPage(pageNumber) {
            try {
                const response = await fetch(ENDPOINT, {
                    method: "POST",
                    headers: HEADERS,
                    body: JSON.stringify({
                        operationName: "GetCatalogPage",
                        variables: {
                            alias: cleanedAlias,
                            limit: PER_PAGE,
                            offset: (pageNumber - 1) * PER_PAGE,
                            params: {
                                page: String(pageNumber),
                                binary_filters: []
                            }
                        },
                        query: catalogQuery
                    })
                });
                const res = await response.json();
                return { status: 'ok', page: pageNumber, products: res.data?.categoryListing?.page?.products || [] };
            } catch (err) {
                return { status: 'error', page: pageNumber, message: err.message };
            }
        }

        let currentPage = 1;
        let hasMore = true;
        let totalSavedProducts = 0;

        while (hasMore) {
            const pageNumbers = [];
            for (let i = 0; i < CONCURRENCY_SIZE; i++) {
                pageNumbers.push(currentPage + i);
            }

            logger(`📥 Запрос страниц с ${pageNumbers[0]} по ${pageNumbers[pageNumbers.length - 1]}...`, 0);

            const promises = pageNumbers.map(pNum => fetchPage(pNum));
            const results = await Promise.all(promises);

            results.sort((a, b) => a.page - b.page);

            let productsFoundInBatch = 0;

            for (const res of results) {
                if (res.status === 'error' || res.products.length === 0) {
                    hasMore = false;
                    continue;
                }

                productsFoundInBatch += res.products.length;

                for (const item of res.products) {
                    const prod = item?.product;
                    if (!prod || !prod.id) continue;

                    // Добавили urlText в SQL-запрос и блок ON DUPLICATE KEY UPDATE
                    const sql = `
                        INSERT INTO products (id, name, ordersCount, urlText, categoryId) 
                        VALUES (?, ?, ?, ?, ?) 
                        ON DUPLICATE KEY UPDATE 
                            name = VALUES(name), 
                            ordersCount = VALUES(ordersCount),
                            urlText = VALUES(urlText)
                    `;
                    
                    await connection.query(sql, [
                        prod.id, 
                        prod.name || null, 
                        prod.ordersCount !== undefined ? prod.ordersCount : 0, 
                        prod.urlText || null, // Записываем ЧПУ алиас товара
                        TARGET_CATEGORY_ID
                    ]);
                    
                    totalSavedProducts++;
                }
            }

            if (productsFoundInBatch === 0) {
                hasMore = false;
                break;
            }
            
            logger(`📊 Всего собрано продуктов: ${totalSavedProducts}`, 0);

            currentPage += CONCURRENCY_SIZE;
            await delay(200); 
        }

        logger(`🏁 Парсинг товаров завершен! Всего добавлено в базу: ${totalSavedProducts}`, 100);
        return { success: true, total: totalSavedProducts };

    } catch (e) {
        logger(`❌ Критическая ошибка при парсинге продуктов: ${e.message}`, 0);
        return { error: e.message };
    } finally {
        if (connection) connection.release();
    }
}

module.exports = { parseProducts };