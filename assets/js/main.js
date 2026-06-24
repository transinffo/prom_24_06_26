document.addEventListener('DOMContentLoaded', () => {
    // Динамически подставляем год и текущий домен в футер без жесткой привязки
    document.getElementById('current-year').innerText = new Date().getFullYear();
    document.getElementById('current-domain').innerText = window.location.hostname;
});

function toggleMenu() {
    const toggleBtn = document.querySelector('.menu-toggle');
    const navMenu = document.querySelector('.main-nav');
    
    toggleBtn.classList.toggle('active');
    navMenu.classList.toggle('active');
}