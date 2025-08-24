const fs = require('fs');
const path = require('path');

const filePath = path.join(__dirname, 'test.csv');
const numRows = 60000;
const headers = 'id,name,email,age,department,salary,hire_date,status\n';

let csvContent = headers;

for (let i = 1; i <= numRows; i++) {
    const id = i;
    const name = `User ${i}`;
    const email = `user${i}@example.com`;
    const age = Math.floor(Math.random() * (60 - 20 + 1)) + 20; // Age between 20 and 80
    const department = `Dept${(i % 5) + 1}`;
    const salary = Math.floor(Math.random() * (100000 - 50000 + 1)) + 50000;
    const hire_date = `202${Math.floor(Math.random() * 5)}-${String(Math.floor(Math.random() * 12) + 1).padStart(2, '0')}-${String(Math.floor(Math.random() * 28) + 1).padStart(2, '0')}`;
    const status = (i % 10 === 0) ? 'inactive' : 'active'; // Some inactive users

    csvContent += `${id},${name},${email},${age},${department},${salary},${hire_date},${status}\n`;
}

fs.writeFileSync(filePath, csvContent);
console.log(`Generated ${numRows} rows in ${filePath}`);