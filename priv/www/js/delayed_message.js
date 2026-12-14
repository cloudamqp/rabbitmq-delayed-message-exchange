$(document).on('change', '#add-new-exchange select[name="type"]', function() {
    var form = $(this).closest('form');
    var row = form.find('#arguments .mf').filter(function() {
        return $(this).find('input[name$="_mfkey"]').val() === 'x-delayed-type';
    });

    if ($(this).val() === 'x-delayed-message') {
        if (row.length > 0) return;
        var last = form.find('#arguments .mf').last();
        last.find('input[name$="_mfkey"]').val('x-delayed-type');
        last.find('input[name$="_mfvalue"]').val('direct');
        last.find('select[name$="_mftype"]').val('string');
    } else {
        row.remove();
    }
    update_multifields();
});
