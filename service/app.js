// service/app.js

const http = require('http');
const mysql = require('mysql2/promise');
const fs = require('fs');
const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../.env') });

const treeVisualizer = require('./print_global_cat_tree.js');
const companyEnricher = require('./expand_companies_data.js');
const productsParser = require('./products_parsing.js'); 

const dbPool = mysql.createPool({
    host: process.env.DB_HOST,
    user: process.env.DB_USER,
    database: process.env.DB_NAME,
    password: process.env.DB_PASS,
    waitForConnections: true,
    connectionLimit: 5,
    queueLimit: 0
});

const ENDPOINT = "https://prom.ua/graphql";
const HEADERS = {
    "Content-Type": "application/json",
    "x-requested-with": "XMLHttpRequest",
    "x-language": "uk", 
    "x-source": "PORTAL"
};

const treeQuery = `
    query GetSmartCategoryBranch($categoryId: Long!) {
      category(id: $categoryId) {
        id alias caption url isLastLevel
        children { id alias caption url isLastLevel }
      }
    }
`;

const companyQuery = `
    query GetListingCompanies($alias: String!) {
      categoryListing(alias: $alias) {
        page { companyIds }
      }
    }
`;

const delay = ms => new Promise(res => setTimeout(res, ms));
let clients = [];

function sendToFrontend(type, data) {
    clients.forEach(client => {
        client.write(`data: ${JSON.stringify({ type, ...data })}\n\n`);
    });
}

function cleanUrl(fullUrl) {
    if (!fullUrl) return '';
    return fullUrl.replace(/^https?:\/\/prom\.ua/, '');
}

async function getCompanyIds(alias) {
    if (!alias) return [];
    try {
        const response = await fetch(ENDPOINT, {
            method: "POST",
            headers: HEADERS,
            body: JSON.stringify({
                operationName: "GetListingCompanies",
                variables: { alias: alias },
                query: companyQuery
            })
        });
        const res = await response.json();
        return res.data?.categoryListing?.page?.companyIds || [];
    } catch (e) {
        sendToFrontend('log', { message: `❌ Ошибка API компаний для alias ${alias}: ${e.message}`, progress: null });
        return [];
    }
}

async function saveCompanies(connection, companyIds, categoryId) {
    if (!companyIds || companyIds.length === 0) return 0;
    const sql = `
        INSERT INTO companies (id, cat_id) 
        VALUES ? 
        ON DUPLICATE KEY UPDATE cat_id = VALUES(cat_id)
    `;
    const values = companyIds.map(id => [id, categoryId]);
    const [result] = await connection.query(sql, [values]);
    return result.affectedRows; 
}

let stats = { categories: 0, companies: 0 };
let uniqueCompaniesInSession = new Set(); 

async function parseCategoryRecursive(categoryId, parentId, currentLevel) {
    let connection;
    try {
        connection = await dbPool.getConnection();
        const response = await fetch(ENDPOINT, {
            method: "POST", headers: HEADERS,
            body: JSON.stringify({
                operationName: "GetSmartCategoryBranch",
                variables: { categoryId: categoryId },
                query: treeQuery
            })
        });

        const result = await response.json();
        const rawCategory = result.data?.category;
        if (!rawCategory || !rawCategory.caption) return;

        stats.categories++;
        const shortUrl = cleanUrl(rawCategory.url);

        sendToFrontend('log', { 
            message: `[Lvl ${currentLevel}] Категория: "${rawCategory.caption}" (ID: ${rawCategory.id})`,
            stats, progress: null 
        });

        await connection.query(
            `INSERT INTO categories (id, alias, caption, url, parent_id) VALUES (?, ?, ?, ?, ?) 
             ON DUPLICATE KEY UPDATE alias=?, caption=?, url=?, parent_id=?`,
            [rawCategory.id, rawCategory.alias, rawCategory.caption, shortUrl, parentId, rawCategory.alias, rawCategory.caption, shortUrl, parentId]
        );

        const isLeaf = rawCategory.isLastLevel || !rawCategory.children || rawCategory.children.length === 0;

        if (isLeaf) {
            const companyIds = await getCompanyIds(rawCategory.alias);
            if (companyIds.length > 0) {
                await saveCompanies(connection, companyIds, rawCategory.id);
                companyIds.forEach(id => uniqueCompaniesInSession.add(id));
                stats.companies = uniqueCompaniesInSession.size;

                sendToFrontend('log', { 
                    message: `    -> Найдено компаний на конечном уровне: ${companyIds.length} (Общих уникальных: ${stats.companies})`,
                    stats, progress: null
                });
            }
        }

        await delay(150);

        if (rawCategory.children && rawCategory.children.length > 0 && !rawCategory.isLastLevel) {
            for (const child of rawCategory.children) {
                if (child.isLastLevel) {
                    stats.categories++;
                    const childShortUrl = cleanUrl(child.url);

                    sendToFrontend('log', { 
                        message: `    [Lvl ${currentLevel + 1}] Финальный ребенок: "${child.caption}" (ID: ${child.id})`,
                        stats, progress: null
                    });
                    
                    await connection.query(
                        `INSERT INTO categories (id, alias, caption, url, parent_id) VALUES (?, ?, ?, ?, ?) 
                         ON DUPLICATE KEY UPDATE alias=?, caption=?, url=?, parent_id=?`,
                        [child.id, child.alias, child.caption, childShortUrl, rawCategory.id, child.alias, child.caption, childShortUrl, rawCategory.id]
                    );

                    const childCompanies = await getCompanyIds(child.alias);
                    if (childCompanies.length > 0) {
                        await saveCompanies(connection, childCompanies, child.id);
                        childCompanies.forEach(id => uniqueCompaniesInSession.add(id));
                        stats.companies = uniqueCompaniesInSession.size;
                    }
                    await delay(100);
                } else {
                    await delay(100);
                    await parseCategoryRecursive(child.id, rawCategory.id, currentLevel + 1);
                }
            }
        }
    } catch (error) {
        sendToFrontend('log', { message: `❌ Сбой на ID категории ${categoryId}: ${error.message}`, progress: null });
    } finally {
        if (connection) connection.release();
    }
}

async function runParser() {
    stats = { categories: 0, companies: 0 };
    uniqueCompaniesInSession.clear();
    sendToFrontend('start', { message: 'Очистка таблиц в базе данных...' });
    
    let connection;
    try {
        connection = await dbPool.getConnection();
        await connection.query('TRUNCATE TABLE `companies`');
        await connection.query('TRUNCATE TABLE `categories`');
        sendToFrontend('log', { message: '🧹 Таблицы categories и companies успешно очищены.', stats, progress: null });
    } catch (dbError) {
        sendToFrontend('log', { message: `Не удалось очистить таблицы: ${dbError.message}`, progress: null });
        if (connection) connection.release();
        return; 
    } finally {
        if (connection) connection.release();
    }

    sendToFrontend('log', { message: '🚀 Старт импорта корневой категории ID: 1', stats, progress: null });
    const startTime = Date.now();
    await parseCategoryRecursive(1, null, 1);
    const duration = ((Date.now() - startTime) / 1000).toFixed(1);
    
    sendToFrontend('done', { message: `Импорт успешно завершен за ${duration} сек! Всего категорий в БД: ${stats.categories}` });
}

// Контентная часть для страницы Пром Компании
const companiesPageHtml = `
<style>
    .companies-container {
        width: 1200px;
        margin: 20px auto;
        padding: 0 15px;
        box-sizing: border-box;
    }
    .content-white-box {
        background: #ffffff;
        border-radius: 8px;
        padding: 25px;
        box-shadow: 0 4px 12px rgba(0, 0, 0, 0.05);
        margin-bottom: 20px;
    }
    .filter-title {
        margin-top: 0;
        margin-bottom: 20px;
        color: #2c3e50;
    }
    .filter-row {
        display: flex;
        gap: 15px;
        margin-bottom: 20px;
    }
    .filter-col {
        flex: 1;
    }
    .filter-select, .filter-input {
        width: 100%;
        padding: 10px;
        border: 1px solid #cccccc;
        border-radius: 4px;
        box-sizing: border-box;
        font-size: 14px;
    }
    .filter-actions {
        display: flex;
        justify-content: center;
        gap: 15px;
    }
    .btn-primary {
        background: #2980b9;
        color: #fff;
        border: none;
        padding: 10px 25px;
        border-radius: 4px;
        cursor: pointer;
        font-weight: bold;
    }
    .btn-primary:hover { background: #2171a3; }
    .btn-secondary {
        background: #e0e0e0;
        color: #333;
        border: none;
        padding: 10px 25px;
        border-radius: 4px;
        cursor: pointer;
        font-weight: bold;
    }
    .btn-secondary:hover { background: #d0d0d0; }

    /* Панель иконок экспорта над таблицей */
    .table-header-bar {
        display: none; 
        justify-content: flex-end;
        align-items: center;
        gap: 10px;
        margin-bottom: 10px;
        padding-right: 5px;
    }
    .export-label {
        font-size: 13px;
        font-weight: bold;
        color: #7f8c8d;
    }
    .btn-export {
        border: none;
        padding: 6px 14px;
        font-size: 11px;
        font-weight: bold;
        color: white;
        border-radius: 4px;
        cursor: pointer;
        text-transform: uppercase;
        transition: opacity 0.2s;
    }
    .btn-export:hover { opacity: 0.9; }
    .btn-csv { background: #1abc9c; }
    .btn-excel { background: #27ae60; }
    .btn-xml { background: #d35400; }
    .btn-json { background: #34495e; }

    /* Стили таблицы */
    .table-responsive {
        width: 100%;
        overflow-x: auto;
        background: #ffffff;
        border-radius: 8px;
        box-shadow: 0 4px 12px rgba(0, 0, 0, 0.05);
        display: none;
    }
    .companies-table {
        width: 100%;
        border-collapse: collapse;
        font-size: 13px;
        text-align: left;
    }
    .companies-table th {
        background: #2c3e50;
        color: #ffffff;
        padding: 12px 10px;
        font-weight: bold;
        white-space: nowrap;
    }
    .companies-table td {
        padding: 10px;
        border-bottom: 1px solid #e0e0e0;
        max-width: 200px;
        overflow: hidden;
        text-overflow: ellipsis;
        white-space: nowrap;
    }
    .companies-table tr:hover {
        background: #f8f9fa;
    }
</style>

<div class="companies-container">
    <div class="content-white-box">
        <form id="companies-filter-form" class="filter-form">
            <h3 class="filter-title" id="main-filter-title">Найти Пром Компании</h3>
            
            <div class="filter-row">
                <div class="filter-col" id="categories-column">
                    <div class="select-wrapper">
                        <select name="category_id" class="filter-select main-category-select" data-level="0">
                            <option value="">Все категории</option>
                        </select>
                    </div>
                </div>

                <div class="filter-col">
                    <input type="text" id="filter-keywords" name="keywords" class="filter-input" placeholder="Поиск по названию компании...">
                </div>

                <div class="filter-col">
                    <input type="number" name="company_age" class="filter-input" placeholder="Возраст компании (в разработке)" min="0" disabled>
                </div>
            </div>

            <div class="filter-actions">
                <button type="submit" class="btn-primary">Поиск</button>
                <button type="button" id="btn-reset-filter" class="btn-secondary">Сброс</button>
            </div>
        </form>
    </div>

    <div class="table-header-bar" id="export-actions-bar">
        <span class="export-label">Загрузить в:</span>
        <button type="button" class="btn-export btn-csv" onclick="exportData('csv')">csv</button>
        <button type="button" class="btn-export btn-excel" onclick="exportData('excel')">excel</button>
        <button type="button" class="btn-export btn-xml" onclick="exportData('xml')">xml</button>
        <button type="button" class="btn-export btn-json" onclick="exportData('json')">json</button>
    </div>

    <div class="table-responsive" id="table-block">
        <table class="companies-table">
            <thead>
                <tr>
                    <th>№</th>
                    <th>ссылка на Пром</th>
                    <th>возраст</th>
                    <th>% поз. отзыв.</th>
                    <th>сайт</th>
                    <th>email</th>
                    <th>адрес</th>
                    <th>телефон</th>
                </tr>
            </thead>
            <tbody id="companies-tbody">
            </tbody>
        </table>
    </div>
    <div id="loading-trigger" style="text-align: center; padding: 20px; font-weight: bold; color: #7f8c8d; min-height: 30px; display: none;">
        Загрузка компаний...
    </div>
</div>

<script>
document.addEventListener('DOMContentLoaded', () => {
    const filterForm = document.getElementById('companies-filter-form');
    const categoriesColumn = document.getElementById('categories-column');
    const tableBlock = document.getElementById('table-block');
    const exportBar = document.getElementById('export-actions-bar');
    const tbody = document.getElementById('companies-tbody');
    const resetBtn = document.getElementById('btn-reset-filter');
    const loadingTrigger = document.getElementById('loading-trigger');
    const mainTitle = document.getElementById('main-filter-title');

    let currentOffset = 0;
    let limit = 20;
    let isThrottled = false;
    let hasMoreData = false; 
    let rowNumber = 1;

    window.getCleanDomain = function(url) {
        if (!url) return '';
        try {
            let domain = url.replace(/^(https?:\\/\\/)?(www\\.)?/, '');
            if (domain.endsWith('/')) domain = domain.slice(0, -1);
            return domain.split('/')[0];
        } catch(e) {
            return 'Ссылка';
        }
    }

    window.getSelectedCategoryId = function() {
        const selects = Array.from(categoriesColumn.querySelectorAll('select'));
        for (let i = selects.length - 1; i >= 0; i--) {
            if (selects[i].value) return selects[i].value;
        }
        return '';
    }

    async function loadCompanies(isNewSearch = false) {
        if (isThrottled) return;
        if (!isNewSearch && !hasMoreData) return;

        isThrottled = true;
        loadingTrigger.style.display = 'block';

        if (isNewSearch) {
            currentOffset = 0;
            rowNumber = 1;
            tbody.innerHTML = '';
            hasMoreData = true;
            tableBlock.style.display = 'block';
            exportBar.style.display = 'flex';
        }

        const catId = window.getSelectedCategoryId();
        const keywords = document.getElementById('filter-keywords').value.trim();

        const params = new URLSearchParams();
        if (catId) params.append('cat_id', catId);
        if (keywords) params.append('keywords', keywords);
        params.append('offset', currentOffset);

        try {
            const response = await fetch('/api/get-companies?' + params.toString());
            if (!response.ok) throw new Error('Ошибка бэкенда');
            const data = await response.json();

            if (!data || data.length === 0) {
                hasMoreData = false;
                if (isNewSearch) {
                    tbody.innerHTML = '<tr><td colspan="8" style="text-align:center; padding:20px; color:#95a5a6;">Компании не найдены</td></tr>';
                    exportBar.style.display = 'none';
                }
                loadingTrigger.style.display = 'none';
                isThrottled = false;
                return;
            }

            data.forEach(company => {
                const tr = document.createElement('tr');
                const promUrl = 'https://prom.ua/ua/c' + company.id + '-' + (company.slug || '') + '.html';
                const cleanSiteName = window.getCleanDomain(company.webSiteUrl);

                tr.innerHTML = 
                    '<td style="font-weight:bold; color:#7f8c8d;">' + (rowNumber++) + '</td>' +
                    '<td title="' + (company.name || '') + '"><a href="' + promUrl + '" target="_blank">' + (company.name || '') + '</a></td>' +
                    '<td>' + (company.ageYears !== null ? company.ageYears : '') + '</td>' +
                    '<td>' + (company.pos_percent !== null ? company.pos_percent + '%' : '') + '</td>' +
                    '<td>' + (company.webSiteUrl ? '<a href="' + company.webSiteUrl + '" target="_blank">' + cleanSiteName + '</a>' : '') + '</td>' +
                    '<td>' + (company.contactEmail || '') + '</td>' +
                    '<td title="' + (company.addressText || '') + '">' + (company.addressText || '') + '</td>' +
                    '<td title="' + (company.phones || '') + '">' + (company.phones || '') + '</td>';
                tbody.appendChild(tr);
            });

            currentOffset += data.length;
            
            if (data.length < limit) {
                hasMoreData = false; 
                loadingTrigger.style.display = 'none';
            }

        } catch (err) {
            console.error('Ошибка при получении компаний:', err);
        } finally {
            isThrottled = false;
            if (!hasMoreData) {
                loadingTrigger.style.display = 'none';
            }
        }
    }

    // Всегда запрашивает общее число компаний в БД (без фильтров)
    async function fetchTotalAll() {
        try {
            const response = await fetch('/api/get-companies?get_total_only=1');
            if (response.ok) {
                const result = await response.json();
                if (result.total !== undefined) {
                    mainTitle.textContent = 'Найти Пром Компании (всего: ' + result.total + ')';
                }
            }
        } catch(e) {}
    }

    filterForm.addEventListener('submit', (e) => {
        e.preventDefault();
        loadCompanies(true);
    });

    window.addEventListener('scroll', () => {
        if (!hasMoreData || isThrottled) return;
        const documentHeight = document.documentElement.scrollHeight;
        const currentScroll = window.innerHeight + window.scrollY;
        if (documentHeight - currentScroll < 150) {
            loadCompanies(false);
        }
    });

    async function loadSubcategories(parentId, currentLevel) {
        try {
            const response = await fetch('/api/get-categories?parent_id=' + parentId);
            if (!response.ok) return;
            const categories = await response.json();
            if (!categories || categories.length === 0) return;

            const nextLevel = currentLevel + 1;
            const selectWrapper = document.createElement('div');
            selectWrapper.className = 'select-wrapper';
            selectWrapper.style.marginTop = '12px';
            
            let optionsHtml = '<option value="">Все подкатегории</option>';
            categories.forEach(cat => {
                optionsHtml += '<option value="' + cat.id + '">' + cat.caption + ' (' + (cat.company_count || 0) + ')</option>';
            });

            selectWrapper.innerHTML = '<select class="filter-select" data-level="' + nextLevel + '">' + optionsHtml + '</select>';
            categoriesColumn.appendChild(selectWrapper);
            selectWrapper.querySelector('select').addEventListener('change', handleCategoryChange);
        } catch (error) {
            console.error(error);
        }
    }

    function handleCategoryChange(e) {
        const currentSelect = e.target;
        const currentLevel = parseInt(currentSelect.dataset.level, 10);
        const selectedValue = currentSelect.value;

        const allWrappers = categoriesColumn.querySelectorAll('.select-wrapper');
        allWrappers.forEach((wrapper, index) => {
            if (index > currentLevel) wrapper.remove();
        });

        if (selectedValue) {
            loadSubcategories(selectedValue, currentLevel);
        }
    }

    async function initFirstLevel() {
        try {
            const response = await fetch('/api/get-categories?parent_id=null');
            if (!response.ok) return;
            const categories = await response.json();
            
            const mainSelect = categoriesColumn.querySelector('.main-category-select');
            mainSelect.innerHTML = '<option value="">Все категории</option>';
            
            categories.forEach(cat => {
                const opt = document.createElement('option');
                opt.value = cat.id;
                opt.textContent = cat.caption + ' (' + (cat.company_count || 0) + ')';
                mainSelect.appendChild(opt);
            });
        } catch (err) {
            console.error(err);
        }
    }

    resetBtn.addEventListener('click', () => {
        document.getElementById('filter-keywords').value = '';
        filterForm.reset();

        const allWrappers = categoriesColumn.querySelectorAll('.select-wrapper');
        allWrappers.forEach((wrapper, index) => {
            if (index > 0) wrapper.remove();
        });

        initFirstLevel();

        tbody.innerHTML = '';
        tableBlock.style.display = 'none';
        exportBar.style.display = 'none';
        loadingTrigger.style.display = 'none';
        hasMoreData = false;
        currentOffset = 0;
        rowNumber = 1;
        fetchTotalAll();
    });

    window.exportData = function(format) {
        const catId = window.getSelectedCategoryId();
        const keywords = document.getElementById('filter-keywords').value.trim();

        const params = new URLSearchParams();
        params.append('format', format);
        if (catId) params.append('cat_id', catId);
        if (keywords) params.append('keywords', keywords);

        window.open('/api/export-companies?' + params.toString(), '_blank');
    }

    const mainSelect = categoriesColumn.querySelector('.main-category-select');
    mainSelect.addEventListener('change', handleCategoryChange);
    initFirstLevel();
    fetchTotalAll();
});
</script>
`;

// Админка парсера
const htmlPage = `
<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="UTF-8">
    <title>Prom.ua Parser Dashboard</title>
    <style>
        body { font-family: Arial, sans-serif; background: #f4f6f9; color: #333; margin: 40px; }
        .container { max-width: 900px; background: white; padding: 30px; border-radius: 8px; box-shadow: 0 4px 15px rgba(0,0,0,0.05); }
        h1 { color: #2c3e50; margin-top: 0; }
        .btn-group { display: flex; gap: 15px; margin-bottom: 20px; }
        button { border: none; padding: 12px 25px; font-size: 16px; border-radius: 4px; cursor: pointer; font-weight: bold; color: white; }
        .btn-start { background: #27ae60; }
        .btn-start:hover { background: #219653; }
        .btn-json { background: #9b59b6; }
        .btn-json:hover { background: #8e44ad; }
        .btn-enrich { background: #2980b9; }
        .btn-enrich:hover { background: #1f6391; }
        .btn-products { background: #e67e22; }
        .btn-products:hover { background: #d35400; }
        .btn-copy { background: #7f8c8d; padding: 6px 12px; font-size: 12px; float: right; margin-bottom: 5px; }
        button:disabled { background: #bdc3c7; cursor: not-allowed; }
        .progress-box { margin-top: 25px; display: none; }
        .progress-bar-container { background: #e0e0e0; border-radius: 6px; height: 20px; width: 100%; overflow: hidden; position: relative; margin-top: 10px; }
        .progress-bar { background: linear-gradient(90deg, #3498db, #2ecc71); height: 100%; width: 0%; transition: width 0.2s ease; position: relative; }
        .counters { display: flex; gap: 20px; margin-top: 15px; font-size: 15px; }
        .counter-item { background: #ecf0f1; padding: 10px 15px; border-radius: 4px; flex: 1; font-weight: bold; }
        #timer { color: #e74c3c; font-variant-numeric: tabular-nums; }
        .layout { display: grid; grid-template-columns: 1fr; gap: 20px; margin-top: 20px; }
        .box-title { font-weight: bold; margin-bottom: 5px; color: #34495e; }
        #log { background: #2c3e50; color: #ecf0f1; padding: 15px; border-radius: 6px; height: 250px; overflow-y: auto; font-family: monospace; font-size: 13px; white-space: pre-wrap; }
        .json-wrapper { display: none; margin-top: 20px; }
        #jsonTree { background: #1e1e1e; color: #9cdcfe; padding: 15px; border-radius: 6px; height: 400px; overflow: auto; font-family: monospace; font-size: 13px; white-space: pre; border: 1px solid #333; }
        .err-msg { color: #ff6b6b; font-weight: bold; }
        .success-msg { color: #2ecc71; font-weight: bold; }
    </style>
</head>
<body>
    <div class="container">
        <h1>Панель управления парсером Prom.ua</h1>
        <p>Текущий статус: <strong>Готов к работе</strong></p>
        <div class="btn-group">
            <button id="startBtn" class="btn-start" onclick="startParsing()">Запустить парсинг</button>
            <button id="treeBtn" class="btn-json" onclick="loadJsonTree()">Показать дерево JSON</button>
            <button id="enrichBtn" class="btn-enrich" onclick="runEnrichment()">Обогатить профили компаний</button>
            <button id="productsBtn" class="btn-products" onclick="runProductsParsing()">Парсинг товаров</button>
        </div>
        <div class="progress-box" id="progressBox">
            <h3><span id="processTitle">Процесс сбора данных</span> (Время: <span id="timer">00:00</span> сек)</h3>
            <div class="progress-bar-container">
                <div class="progress-bar" id="progressBar"></div>
            </div>
            <div class="counters" id="parserCounters">
                <div class="counter-item">Категорий обработано: <span id="countCat">0</span></div>
                <div class="counter-item">Уникальных компаний in БД: <span id="countComp">0</span></div>
            </div>
        </div>
        <div class="layout">
            <div>
                <div class="box-title">Лог терминала:</div>
                <div id="log">Ожидание команд...</div>
            </div>
            <div class="json-wrapper" id="jsonWrapper">
                <div class="box-title">Сгенерированное дерево категорий (JSON): <button class="btn-copy" onclick="copyJson()">Скопировать JSON</button></div>
                <div id="jsonTree">Загрузка структуры...</div>
            </div>
        </div>
    </div>
    <script>
        let sse; let timerInterval; let seconds = 0;
        function toggleButtons(disabled) {
            document.getElementById('startBtn').disabled = disabled;
            document.getElementById('enrichBtn').disabled = disabled;
            document.getElementById('productsBtn').disabled = disabled;
        }
        function startTimer() {
            seconds = 0; clearInterval(timerInterval);
            timerInterval = setInterval(() => {
                seconds++; let mins = Math.floor(seconds / 60); let secs = seconds % 60;
                document.getElementById('timer').innerText = mins < 10 ? '0' + mins : mins + ':' + (secs < 10 ? '0' + secs : secs);
            }, 1000);
        }
        function initSSE(onCustomMessage) {
            if (sse) sse.close();
            sse = new EventSource('/stream-logs'); sse.onmessage = onCustomMessage;
            sse.onerror = function() { clearInterval(timerInterval); sse.close(); toggleButtons(false); };
        }
        function startParsing() {
            toggleButtons(true); document.getElementById('jsonWrapper').style.display = 'none';
            document.getElementById('progressBox').style.display = 'block'; document.getElementById('parserCounters').style.display = 'flex';
            document.getElementById('processTitle').innerText = "Процесс сбора данных";
            const logDiv = document.getElementById('log'); logDiv.innerHTML = "Подключение к серверу событий...\\n";
            document.getElementById('progressBar').style.width = '5%'; startTimer();
            initSSE(function(event) {
                const data = JSON.parse(event.data);
                if (data.type === 'start') {
                    logDiv.innerHTML += '<span class="success-msg">' + data.message + '</span>\\n';
                    document.getElementById('progressBar').style.width = '10%';
                }
                if (data.type === 'log') {
                    logDiv.innerHTML += data.message + '\\n'; logDiv.scrollTop = logDiv.scrollHeight;
                    if (data.stats) {
                        document.getElementById('countCat').innerText = data.stats.categories;
                        document.getElementById('countComp').innerText = data.stats.companies;
                    }
                    if (data.progress !== null && data.progress !== undefined) {
                        document.getElementById('progressBar').style.width = data.progress + '%';
                    } else {
                        let currentWidth = parseFloat(document.getElementById('progressBar').style.width);
                        if (currentWidth < 95) document.getElementById('progressBar').style.width = (currentWidth + 0.3) + '%';
                    }
                }
                if (data.type === 'done') {
                    logDiv.innerHTML += '<span class="success-msg">\\n🏁 ' + data.message + '</span>\\n';
                    document.getElementById('progressBar').style.width = '100%'; toggleButtons(false);
                    clearInterval(timerInterval); sse.close();
                }
            });
            fetch('/start-parse');
        }
        async function runEnrichment() {
            toggleButtons(true); document.getElementById('jsonWrapper').style.display = 'none';
            document.getElementById('progressBox').style.display = 'block'; document.getElementById('parserCounters').style.display = 'none';
            document.getElementById('processTitle').innerText = "Обогащение профилей компаний";
            const logDiv = document.getElementById('log'); logDiv.innerHTML = "⏳ Запуск массового обогащения профилей...\\n";
            document.getElementById('progressBar').style.width = '0%'; startTimer();
            startParsingSSEListener();
            try {
                const response = await fetch('/enrich-test'); const data = await response.json();
                if (data.success) {
                    logDiv.innerHTML += '<span class="success-msg">🚀 Все доступные компании успешно обогащены! Обновлено: ' + (data.updated || 0) + '</span>\\n';
                    document.getElementById('progressBar').style.width = '100%';
                } else { logDiv.innerHTML += '<span class="err-msg">⚠️ Статус: ' + (data.message || 'Ошибка') + '</span>\\n'; }
            } catch(e) { logDiv.innerHTML += '<span class="err-msg">❌ Ошибка связи: ' + e.message + '</span>\\n'; }
            finally { toggleButtons(false); clearInterval(timerInterval); if (sse) sse.close(); logDiv.scrollTop = logDiv.scrollHeight; }
        }
        async function runProductsParsing() {
            toggleButtons(true); document.getElementById('jsonWrapper').style.display = 'none';
            document.getElementById('progressBox').style.display = 'block'; document.getElementById('parserCounters').style.display = 'none';
            document.getElementById('processTitle').innerText = "Парсинг товаров (Категория 11107)";
            const logDiv = document.getElementById('log'); logDiv.innerHTML = "⏳ Инициализация парсинга товаров...\\n";
            document.getElementById('progressBar').style.width = '0%'; startTimer();
            startParsingSSEListener();
            try {
                const response = await fetch('/parse-products'); const data = await response.json();
                if (data.success) {
                    logDiv.innerHTML += '<span class="success-msg">🚀 Парсинг товаров завершен! Всего в базе: ' + (data.total || 0) + '</span>\\n';
                    document.getElementById('progressBar').style.width = '100%';
                } else { logDiv.innerHTML += '<span class="err-msg">⚠️ Ошибка: ' + (data.error || 'Неизвестная ошибка') + '</span>\\n'; }
            } catch(e) { logDiv.innerHTML += '<span class="err-msg">❌ Ошибка сети: ' + e.message + '</span>\\n'; }
            finally { toggleButtons(false); clearInterval(timerInterval); if (sse) sse.close(); logDiv.scrollTop = logDiv.scrollHeight; }
        }
        function startParsingSSEListener() {
            initSSE(function(event) {
                const data = JSON.parse(event.data);
                if (data.type === 'log') {
                    const logDiv = document.getElementById('log'); logDiv.innerHTML += data.message + '\\n';
                    logDiv.scrollTop = logDiv.scrollHeight;
                    if (data.progress !== null && data.progress !== undefined) { document.getElementById('progressBar').style.width = data.progress + '%'; }
                }
            });
        }
        async function loadJsonTree() {
            const block = document.getElementById('jsonWrapper'); const output = document.getElementById('jsonTree');
            block.style.display = 'block'; output.innerText = '// Запрос к БД...';
            try {
                const response = await fetch('/get-json-tree'); const data = await response.json();
                output.innerText = JSON.stringify(data, null, 4);
            } catch (e) { output.innerText = '// Ошибка: ' + e.message; }
        }
        function copyJson() { const text = document.getElementById('jsonTree').innerText; navigator.clipboard.writeText(text).then(() => { alert('JSON скопирован!'); }); }
    </script>
</body>
</html>
`;

// Вспомогательная функция сбора ID всех подкатегорий (для рекурсивного подсчета компаний)
async function getAllSubcategoryIds(db, parentId) {
    let ids = [parentId];
    const [subCats] = await db.query('SELECT id FROM categories WHERE parent_id = ?', [parentId]);
    for (const cat of subCats) {
        const childIds = await getAllSubcategoryIds(db, cat.id);
        ids = ids.concat(childIds);
    }
    return ids;
}

const server = http.createServer(async (req, res) => {
    if (req.url === '/home.html') {
        res.writeHead(301, { 'Location': '/' });
        return res.end();
    }

    if (req.url === '/') {
        try {
            const header = fs.readFileSync(path.join(__dirname, '../header.html'), 'utf8');
            const home = fs.readFileSync(path.join(__dirname, '../home.html'), 'utf8');
            const footer = fs.readFileSync(path.join(__dirname, '../footer.html'), 'utf8');
            
            res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
            res.end(header + home + footer);
        } catch (err) {
            res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
            res.end('Ошибка загрузки файлов шаблона главной страницы.');
        }
    } 
    else if (req.url === '/admin-panel') {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(htmlPage);
    } 
    else if (req.url === '/prom-companies') {
        try {
            const header = fs.readFileSync(path.join(__dirname, '../header.html'), 'utf8');
            const footer = fs.readFileSync(path.join(__dirname, '../footer.html'), 'utf8');
            
            const modifiedHeader = header.replace('nav-link active', 'nav-link').replace('href="/prom-companies" class="nav-link"', 'href="/prom-companies" class="nav-link active"');
            
            res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
            res.end(modifiedHeader + companiesPageHtml + footer);
        } catch (err) {
            res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
            res.end('Ошибка загрузки страницы Пром Компании.');
        }
    }
    else if (req.url.startsWith('/api/get-categories')) {
        try {
            const urlObj = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
            let parentId = urlObj.searchParams.get('parent_id');
            
            let query = '';
            let params = [];
            
            if (parentId === 'null' || parentId === '0' || !parentId) {
                query = 'SELECT `id`, `alias`, `caption`, `url`, `parent_id` FROM `categories` WHERE `parent_id` IS NULL';
            } else {
                query = 'SELECT `id`, `alias`, `caption`, `url`, `parent_id` FROM `categories` WHERE `parent_id` = ?';
                params = [parseInt(parentId, 10)];
            }
            
            const [categories] = await dbPool.query(query, params);
            
            // Динамически считаем количество компаний для каждого пункта с учетом всех уровней вложенности
            for (let cat of categories) {
                const allBranchIds = await getAllSubcategoryIds(dbPool, cat.id);
                const placeholders = allBranchIds.map(() => '?').join(',');
                const [countRes] = await dbPool.query(
                    `SELECT COUNT(DISTINCT id) as total FROM companies WHERE cat_id IN (${placeholders})`,
                    allBranchIds
                );
                cat.company_count = countRes[0].total;
            }
            
            res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
            res.end(JSON.stringify(categories));
        } catch (dbErr) {
            res.writeHead(500, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: dbErr.message }));
        }
    }
    
    else if (req.url.startsWith('/api/get-companies')) {
        try {
            const urlObj = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
            const catId = urlObj.searchParams.get('cat_id');
            const keywords = urlObj.searchParams.get('keywords');
            const getTotalOnly = urlObj.searchParams.get('get_total_only');
            const offset = parseInt(urlObj.searchParams.get('offset') || '0', 10);
            const limit = 20;

            // Если передан флаг get_total_only - ВСЕГДА возвращаем абсолютное общее количество компаний в базе
            if (getTotalOnly === '1') {
                const [countRes] = await dbPool.query('SELECT COUNT(*) as total FROM `companies`');
                res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
                return res.end(JSON.stringify({ total: countRes[0].total }));
            }

            let query = `
                SELECT \`id\`, \`cat_id\`, \`name\`, \`slug\`, \`ageYears\`, \`pos_percent\`, 
                       \`webSiteUrl\`, \`contactPerson\`, \`contactEmail\`, \`addressText\`, \`phones\`, \`mod_date\` 
                FROM \`companies\` 
                WHERE 1=1
            `;
            let params = [];

            if (catId) {
                const allCategoryIds = await getAllSubcategoryIds(dbPool, parseInt(catId, 10));
                const inPlaceholders = allCategoryIds.map(() => '?').join(',');
                query += ` AND \`cat_id\` IN (${inPlaceholders})`;
                params = params.concat(allCategoryIds);
            }

            if (keywords) {
                query += ' AND `name` LIKE ?';
                params.push(`%${keywords}%`);
            }

            query += ' ORDER BY `id` ASC LIMIT ? OFFSET ?';
            params.push(limit, offset);

            const [rows] = await dbPool.query(query, params);

            res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
            res.end(JSON.stringify(rows));
        } catch (dbErr) {
            res.writeHead(500, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: dbErr.message }));
        }
    }
    
    else if (req.url.startsWith('/api/export-companies')) {
        try {
            const urlObj = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
            const format = urlObj.searchParams.get('format') || 'csv';
            const catId = urlObj.searchParams.get('cat_id');
            const keywords = urlObj.searchParams.get('keywords');

            let query = `
                SELECT \`id\`, \`name\`, \`slug\`, \`ageYears\`, \`pos_percent\`, 
                       \`webSiteUrl\`, \`contactEmail\`, \`addressText\`, \`phones\` 
                FROM \`companies\` 
                WHERE 1=1
            `;
            let params = [];

            if (catId) {
                const allCategoryIds = await getAllSubcategoryIds(dbPool, parseInt(catId, 10));
                const inPlaceholders = allCategoryIds.map(() => '?').join(',');
                query += ` AND \`cat_id\` IN (${inPlaceholders})`;
                params = params.concat(allCategoryIds);
            }

            if (keywords) {
                query += ' AND `name` LIKE ?';
                params.push(`%${keywords}%`);
            }

            query += ' ORDER BY `id` ASC';
            const [rows] = await dbPool.query(query, params);

            const filename = `companies_export_${Date.now()}`;

            if (format === 'json') {
                res.writeHead(200, {
                    'Content-Type': 'application/json; charset=utf-8',
                    'Content-Disposition': `attachment; filename="${filename}.json"`
                });
                res.end(JSON.stringify(rows, null, 4));
            } 
            else if (format === 'xml') {
                res.writeHead(200, {
                    'Content-Type': 'application/xml; charset=utf-8',
                    'Content-Disposition': `attachment; filename="${filename}.xml"`
                });
                let xml = '<?xml version="1.0" encoding="UTF-8"?>\n<companies>\n';
                rows.forEach(c => {
                    const promUrl = `https://prom.ua/ua/c${c.id}-${c.slug || ''}.html`;
                    xml += '  <company>\n';
                    xml += `    <id>${c.id}</id>\n`;
                    xml += `    <name><![CDATA[${c.name || ''}]]></name>\n`;
                    xml += `    <prom_url><![CDATA[${promUrl}]]></prom_url>\n`;
                    xml += `    <age>${c.ageYears !== null ? c.ageYears : ''}</age>\n`;
                    xml += `    <pos_percent>${c.pos_percent !== null ? c.pos_percent : ''}</pos_percent>\n`;
                    xml += `    <website><![CDATA[${c.webSiteUrl || ''}]]></website>\n`;
                    xml += `    <email><![CDATA[${c.contactEmail || ''}]]></email>\n`;
                    xml += `    <address><![CDATA[${c.addressText || ''}]]></address>\n`;
                    xml += `    <phones><![CDATA[${c.phones || ''}]]></phones>\n`;
                    xml += '  </company>\n';
                });
                xml += '</companies>';
                res.end(xml);
            } 
            else if (format === 'csv' || format === 'excel') {
                const delimiter = ';';
                const headers = ['№', 'Ссылка на Пром', 'Возраст', '% поз. отзыв.', 'Сайт', 'Email', 'Адрес', 'Телефон'];
                
                let content = headers.join(delimiter) + '\n';
                rows.forEach((c, index) => {
                    const promUrl = `https://prom.ua/ua/c${c.id}-${c.slug || ''}.html`;
                    const row = [
                        index + 1,
                        promUrl,
                        c.ageYears !== null ? c.ageYears : '',
                        c.pos_percent !== null ? c.pos_percent + '%' : '',
                        c.webSiteUrl || '',
                        c.contactEmail || '',
                        (c.addressText || '').replace(/[\r\n;]/g, ' '), 
                        (c.phones || '').replace(/[\r\n;]/g, ' ')
                    ];
                    content += row.map(v => `"${String(v).replace(/"/g, '""')}"`).join(delimiter) + '\n';
                });

                const fileExt = format === 'excel' ? 'xls' : 'csv';
                const contentType = format === 'excel' ? 'application/vnd.ms-excel' : 'text/csv';

                res.writeHead(200, {
                    'Content-Type': `${contentType}; charset=utf-8`,
                    'Content-Disposition': `attachment; filename="${filename}.${fileExt}"`
                });
                
                res.write(Buffer.from('\uFEFF'));
                res.end(content);
            }
        } catch (err) {
            res.writeHead(500, { 'Content-Type': 'text/plain' });
            res.end(`Ошибка экспорта: ${err.message}`);
        }
    }
    
    else if (req.url.startsWith('/assets/')) {
        const filePath = path.join(__dirname, '..', req.url);
        const ext = path.extname(filePath);
        
        const mimeTypes = {
            '.css': 'text/css',
            '.js': 'application/javascript',
            '.svg': 'image/svg+xml',
            '.png': 'image/png',
            '.jpg': 'image/jpeg',
            '.woff2': 'font/woff2'
        };

        if (fs.existsSync(filePath)) {
            res.writeHead(200, { 'Content-Type': mimeTypes[ext] || 'application/octet-stream' });
            fs.createReadStream(filePath).pipe(res);
        } else {
            res.writeHead(404);
            res.end();
        }
    }
    else if (req.url === '/stream-logs') {
        res.writeHead(200, {
            'Content-Type': 'text/event-stream',
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive'
        });
        clients.push(res);
        req.on('close', () => {
            clients = clients.filter(client => client !== res);
        });
    } 
    else if (req.url === '/start-parse') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ status: 'running' }));
        runParser();
    } 
    else if (req.url === '/get-json-tree') {
        const treeData = await treeVisualizer.buildJsonTree(dbPool);
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify(treeData));
    }
    else if (req.url === '/enrich-test') {
        const loggerCallback = (msg, progress = null) => {
            console.log(`[Enricher] ${msg}`);
            sendToFrontend('log', { message: `[Обогащение] ${msg}`, stats, progress });
        };
        const result = await companyEnricher.enrichCompanyData(dbPool, loggerCallback);
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify(result));
    }
    else if (req.url === '/parse-products') { 
        const loggerCallback = (msg, progress = null) => {
            console.log(`[ProductsParser] ${msg}`);
            sendToFrontend('log', { message: `[Товары] ${msg}`, stats, progress });
        };
        const result = await productsParser.parseProducts(dbPool, loggerCallback);
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify(result));
    }
    else {
        res.writeHead(404);
        res.end();
    }
});

const PORT = process.env.PORT;
if (!PORT) {
    console.error("❌ process.env.PORT не найден");
    process.exit(1);
}

if (typeof PORT === 'string' && PORT.includes('.sock')) {
    const fs = require('fs');
    try { if (fs.existsSync(PORT)) fs.unlinkSync(PORT); } catch (e) {}
}

server.listen(PORT, () => {
    console.log(`[Server] Active on ${PORT}`);
});