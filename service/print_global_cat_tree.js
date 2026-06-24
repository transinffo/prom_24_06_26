// print_global_cat_tree.js

/**
 * Функция сборки древовидного JSON из плоской таблицы БД
 * @param {Object} dbPool - пул подключений к MySQL, переданный из app.js
 * @returns {Promise<Array|Object>} - возвращает массив дерева или объект ошибки
 */
async function buildJsonTree(dbPool) {
    let connection;
    try {
        connection = await dbPool.getConnection();
        const [rows] = await connection.query('SELECT id, alias, caption, url, parent_id FROM categories');
        
        const idMap = {};
        const tree = [];

        // Создаем карту объектов
        rows.forEach(row => {
            idMap[row.id] = { ...row, children: [] };
        });

        // Распределяем по родителям
        rows.forEach(row => {
            const currentItem = idMap[row.id];
            if (row.parent_id === null || !idMap[row.parent_id]) {
                tree.push(currentItem); // Корневые элементы
            } else {
                idMap[row.parent_id].children.push(currentItem); // Дочерние элементы
            }
        });

        return tree;
    } catch (e) {
        console.error('Ошибка сборки дерева в модуле:', e);
        return { error: e.message };
    } finally {
        if (connection) connection.release();
    }
}

// Экспортируем функцию, чтобы её можно было вызвать в app.js
module.exports = { buildJsonTree };